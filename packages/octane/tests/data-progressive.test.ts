/**
 * A catalog search whose server answers in parts: provisional results while a
 * request runs, a confirmed page with a cursor for the next, and requests that
 * stop once nothing shows them.
 */
import * as devalue from 'devalue';
import { afterEach, describe, expect, it, vi } from 'vitest';
import {
	createDataOwner,
	createDataStore,
	createReplica,
	memoryStorage,
	pages,
	read,
	view,
	type DataReply,
	type DataStore,
	type PageCursor,
	type PersistOptions,
	type ReadSnapshot,
	type StandardSchema,
	type Transport,
} from '../src/data/index.js';
import { schema, Todo } from './_data-todos.js';

interface Book {
	id: string;
	title: string;
}
/** One page of results, and the cursor of the page after it. */
interface Shelf {
	books: Book[];
	next: string | null;
}
interface Query {
	q: string;
	after?: string;
}

const isShelf = (value: any) =>
	Array.isArray(value?.books) && value.books.every((book: any) => typeof book?.title === 'string');
const query = schema<Query>((value) => typeof value?.q === 'string');
const search = read({
	name: 'catalog.search',
	input: query,
	output: schema<Shelf>(isShelf),
	tags: ['catalog'],
	cancel: true,
});
/** The same search, kept running whoever watches. */
const lookup = read({ name: 'catalog.lookup', input: query, output: search.output });
/** The same search again, whose values are current for a minute. */
const settledSearch = read({
	name: 'catalog.settled',
	input: query,
	output: search.output,
	fresh: 60_000,
});

const byCursor: PageCursor<Query, Shelf, Book> = {
	rows: (shelf) => shelf.books,
	next: (shelf, input) => (shelf.next ? { ...input, after: shelf.next } : null),
};

const shelf = (titles: string[], next: string | null = null): Shelf => ({
	books: titles.map((title) => ({ id: title, title })),
	next,
});
const titles = (handle: { getSnapshot(): { value: unknown } }) => {
	const value = handle.getSnapshot().value as Shelf | Book[] | undefined;
	return (Array.isArray(value) ? value : value?.books)?.map((book) => book.title);
};

/** A request the test answers by hand. */
interface Call {
	readonly input: Query;
	readonly signal: AbortSignal;
	/** Whether the store gave the transport a way to send previews. */
	readonly previews: boolean;
	preview(value: unknown): void;
	finish(value: unknown): void;
	fail(): void;
}

/**
 * A catalog server: every request waits for the test to preview, finish or
 * fail it. A `deaf` one carries on with a request it was told to stop.
 */
function catalog(deaf = false) {
	const calls: Call[] = [];
	const transport: Transport = (request, signal, preview) =>
		new Promise<DataReply>((resolve, reject) => {
			if (!deaf) signal.addEventListener('abort', () => reject(signal.reason), { once: true });
			calls.push({
				input: request.input as Query,
				signal,
				previews: preview !== undefined,
				preview: (value) => preview?.(value),
				finish: (value) => resolve({ ok: true, value }),
				fail: () => reject(new Error('interrupted')),
			});
		});
	const call = async (index: number) => {
		await vi.waitFor(() => expect(calls.length).toBeGreaterThan(index));
		return calls[index]!;
	};
	return { calls, call, transport };
}

const quiet = (ms = 10) => new Promise((resolve) => setTimeout(resolve, ms));
const loaded = (handle: { getSnapshot(): { status: string; preview: boolean } }) =>
	vi.waitFor(() => expect(handle.getSnapshot()).toMatchObject({ status: 'ready', preview: false }));

describe('octane/data previews', () => {
	it('shows each preview, then the reply, to one subscriber with no empty snapshot between', async () => {
		const server = catalog();
		const store = createDataStore({ transport: server.transport });
		const found = store.read(search, { q: 'fern' });
		const seen: ReadSnapshot<Shelf>[] = [];
		found.subscribe(() => seen.push(found.getSnapshot()));

		const request = await server.call(0);
		request.preview(shelf(['Fern Atlas', 'Ferns of the Nroth']));
		// A provisional value is a value to show, and is not a reload of one.
		expect(found.getSnapshot()).toMatchObject({
			status: 'ready',
			preview: true,
			refreshing: false,
		});
		request.preview(shelf(['Fern Atlas', 'Ferns of the Nroth', 'Fern Gardens']));

		// The reply corrects a title the previews carried.
		request.finish(shelf(['Fern Atlas', 'Ferns of the North', 'Fern Gardens', 'Tree Ferns']));
		await loaded(found);
		expect(seen.map((snapshot) => snapshot.value?.books.map((book) => book.title))).toEqual([
			undefined,
			['Fern Atlas', 'Ferns of the Nroth'],
			['Fern Atlas', 'Ferns of the Nroth', 'Fern Gardens'],
			['Fern Atlas', 'Ferns of the North', 'Fern Gardens', 'Tree Ferns'],
		]);
		expect(seen.map((snapshot) => snapshot.preview)).toEqual([false, true, true, false]);
	});

	it('keeps a preview out of the seed and out of storage', async () => {
		const server = catalog();
		const storage = memoryStorage();
		let saved = 0;
		const persist: PersistOptions = {
			partition: 'ada',
			key: 'a session secret of at least sixteen bytes',
			storage: {
				...storage,
				async commit(partition, put, remove) {
					await storage.commit(partition, put, remove);
					if (put.some((item) => item.value !== undefined)) saved++;
				},
			},
		};
		const store = createDataStore({ transport: server.transport, persist });
		const found = store.read(search, { q: 'fern' });
		found.subscribe(() => {});

		const request = await server.call(0);
		request.preview(shelf(['Fern Atlas']));
		expect(titles(found)).toEqual(['Fern Atlas']);
		await quiet(30);
		expect(saved).toBe(0);
		expect((devalue.parse(store.dehydrate()) as { reads: unknown[] }).reads).toEqual([]);

		request.finish(shelf(['Fern Atlas', 'Tree Ferns']));
		await vi.waitFor(() => expect(saved).toBe(1));
		expect((devalue.parse(store.dehydrate()) as { reads: unknown[] }).reads).toHaveLength(1);
	});

	it('removes the preview when the load fails, and loads again when asked to', async () => {
		const server = catalog();
		const store = createDataStore({ transport: server.transport });
		const found = store.read(search, { q: 'fern' });
		found.subscribe(() => {});

		(await server.call(0)).preview(shelf(['Fern Atlas']));
		server.calls[0]!.fail();
		await vi.waitFor(() => expect(found.getSnapshot().status).toBe('error'));
		expect(found.getSnapshot()).toMatchObject({ value: undefined, preview: false });
		// A failed read waits to be asked again.
		await quiet();
		expect(server.calls).toHaveLength(1);

		const retried = found.refresh();
		(await server.call(1)).finish(shelf(['Fern Atlas', 'Tree Ferns']));
		await retried;
		expect(titles(found)).toEqual(['Fern Atlas', 'Tree Ferns']);
		expect(found.getSnapshot().error).toBeUndefined();
	});

	it('keeps a confirmed value on screen through a reload’s previews and its failure', async () => {
		const server = catalog();
		const store = createDataStore({ transport: server.transport });
		const found = store.read(search, { q: 'fern' });
		found.subscribe(() => {});
		(await server.call(0)).finish(shelf(['Fern Atlas', 'Tree Ferns']));
		await loaded(found);

		const reloading = found.refresh();
		(await server.call(1)).preview(shelf(['Fern Atlas']));
		expect(found.getSnapshot()).toMatchObject({ preview: false, refreshing: true });
		expect(titles(found)).toEqual(['Fern Atlas', 'Tree Ferns']);

		server.calls[1]!.fail();
		await reloading;
		expect(found.getSnapshot()).toMatchObject({ status: 'ready', preview: false });
		expect(found.getSnapshot().error).toBeInstanceOf(Error);
		expect(titles(found)).toEqual(['Fern Atlas', 'Tree Ferns']);
	});

	it('shows previews in the order they were sent, and the reply over one still validating', async () => {
		// A validator that answers after as long as the value asks.
		const slow: StandardSchema<unknown, Shelf & { wait: number }> = {
			'~standard': {
				version: 1,
				vendor: 'test',
				validate: (value) =>
					new Promise((resolve) =>
						setTimeout(
							() => resolve({ value: value as Shelf & { wait: number } }),
							(value as { wait: number }).wait,
						),
					),
			},
		};
		const server = catalog();
		const store = createDataStore({ transport: server.transport });
		// Its value is shown for 600 ms from its request, after which only what the next load sends is.
		const found = store.read(read({ name: 'catalog.slow', output: slow, expire: 600 }));
		const seen: unknown[] = [];
		found.subscribe(() => seen.push(titles(found)));

		const request = await server.call(0);
		request.preview({ ...shelf(['First']), wait: 30 });
		request.preview({ ...shelf(['Second']), wait: 0 });
		await vi.waitFor(() => expect(titles(found)).toEqual(['Second']));
		// The first preview validates last, and is older than the one shown.
		await quiet(50);
		expect(titles(found)).toEqual(['Second']);

		request.preview({ ...shelf(['Third']), wait: 40 });
		request.finish({ ...shelf(['Final']), wait: 0 });
		await loaded(found);
		// Once the value expires, no preview of the load that confirmed it is left to show.
		await server.call(1);
		expect(found.getSnapshot()).toMatchObject({ status: 'pending', preview: false });
		expect(seen).toEqual([undefined, ['Second'], ['Final'], undefined]);
	});

	it('tells a reader when the reply confirms the very value it previewed', async () => {
		const server = catalog();
		const store = createDataStore({ transport: server.transport });
		// A read whose value is current once confirmed, so nothing else about it changes.
		const found = store.read(settledSearch, { q: 'fern' });
		const seen: boolean[] = [];
		found.subscribe(() => seen.push(found.getSnapshot().preview));

		const whole = shelf(['Fern Atlas']);
		const request = await server.call(0);
		request.preview(whole);
		request.finish(whole);
		await loaded(found);
		expect(seen).toEqual([false, true, false]);
	});

	it('shows nothing for a preview its schema refuses', async () => {
		const server = catalog();
		const store = createDataStore({ transport: server.transport });
		const found = store.read(search, { q: 'fern' });
		found.subscribe(() => {});

		const request = await server.call(0);
		request.preview({ books: 'none' });
		expect(found.getSnapshot()).toMatchObject({ status: 'pending', preview: false });
		request.finish(shelf(['Fern Atlas']));
		await loaded(found);
		expect(titles(found)).toEqual(['Fern Atlas']);
	});

	it('ignores the previews and the reply of a load another has replaced', async () => {
		const server = catalog();
		const store = createDataStore({ transport: server.transport });
		const found = store.read(lookup, { q: 'fern' });
		found.subscribe(() => {});

		const first = await server.call(0);
		first.preview(shelf(['Fern Atlas']));
		store.invalidate([lookup.name]);
		void found.refresh();
		// The load that replaced it starts with no preview of its own.
		expect(found.getSnapshot()).toMatchObject({ status: 'pending', preview: false });
		const second = await server.call(1);
		first.preview(shelf(['Late']));
		first.finish(shelf(['Late']));
		await quiet();
		expect(found.getSnapshot().status).toBe('pending');

		second.finish(shelf(['Fern Atlas', 'Tree Ferns']));
		await loaded(found);
		expect(titles(found)).toEqual(['Fern Atlas', 'Tree Ferns']);
	});

	it('gives a view no way to preview, since its rows need the bounds of its reply', async () => {
		const server = catalog();
		const store = createDataStore({ transport: server.transport });
		store
			.read(view({ name: 'todos.all', of: Todo, order: [['title', 'asc']] }))
			.subscribe(() => {});
		store.read(search, { q: 'fern' }).subscribe(() => {});
		await server.call(1);
		expect(server.calls.map((call) => call.previews)).toEqual([false, true]);
	});
});

describe('octane/data reads that cancel', () => {
	it('stops a load when its last fetching observer leaves, and not before', async () => {
		const server = catalog();
		const store = createDataStore({ transport: server.transport });
		const fern = store.read(search, { q: 'fern' });
		const stopFirst = fern.subscribe(() => {});
		const stopSecond = fern.subscribe(() => {});
		const stopPaused = fern.subscribe(() => {}, { fetch: false });
		const request = await server.call(0);
		request.preview(shelf(['Fern Atlas']));

		stopFirst();
		expect(request.signal.aborted).toBe(false);
		stopSecond();
		expect(request.signal.aborted).toBe(true);
		expect(fern.getSnapshot()).toMatchObject({ status: 'pending', preview: false });
		stopPaused();

		// What arrives late changes nothing, here or for a later reader.
		request.preview(shelf(['Late']));
		request.finish(shelf(['Late']));
		await quiet();
		expect(fern.getSnapshot().status).toBe('pending');

		fern.subscribe(() => {});
		(await server.call(1)).finish(shelf(['Fern Atlas', 'Tree Ferns']));
		await loaded(fern);
		expect(titles(fern)).toEqual(['Fern Atlas', 'Tree Ferns']);
	});

	it('leaves a load running while a prefetch or a refresh waits on it', async () => {
		const server = catalog();
		const store = createDataStore({ transport: server.transport });
		const fern = store.read(search, { q: 'fern' });
		const stop = fern.subscribe(() => {});
		const fetched = store.prefetch(search, { q: 'fern' });
		stop();
		const request = await server.call(0);
		expect(request.signal.aborted).toBe(false);
		request.finish(shelf(['Fern Atlas']));
		await fetched;
		expect(titles(fern)).toEqual(['Fern Atlas']);

		const stopAgain = fern.subscribe(() => {});
		const refreshed = fern.refresh();
		stopAgain();
		const again = await server.call(1);
		expect(again.signal.aborted).toBe(false);
		again.finish(shelf(['Fern Atlas', 'Tree Ferns']));
		await refreshed;
		expect(titles(fern)).toEqual(['Fern Atlas', 'Tree Ferns']);

		// The load after one that was waited on stops as any other does.
		store.invalidate(['catalog']);
		const stopLast = fern.subscribe(() => {});
		const last = await server.call(2);
		stopLast();
		expect(last.signal.aborted).toBe(true);
	});

	it('keeps the confirmed value when its reload is stopped', async () => {
		const server = catalog();
		const store = createDataStore({ transport: server.transport });
		const fern = store.read(search, { q: 'fern' });
		const stop = fern.subscribe(() => {});
		(await server.call(0)).finish(shelf(['Fern Atlas']));
		await loaded(fern);

		store.invalidate(['catalog']);
		const reload = await server.call(1);
		stop();
		expect(reload.signal.aborted).toBe(true);
		expect(fern.getSnapshot()).toMatchObject({ status: 'ready', refreshing: false, stale: true });
		expect(titles(fern)).toEqual(['Fern Atlas']);
	});

	it('leaves the load of a read that does not cancel running with no observer', async () => {
		const server = catalog();
		const store = createDataStore({ transport: server.transport });
		const fern = store.read(lookup, { q: 'fern' });
		const stop = fern.subscribe(() => {});
		const request = await server.call(0);
		stop();
		expect(request.signal.aborted).toBe(false);
		request.finish(shelf(['Fern Atlas']));
		await loaded(fern);
	});

	it('starts no load for a read let go while its saved value was looked up, unless one is waited on', async () => {
		const server = catalog();
		const store = createDataStore({
			transport: server.transport,
			persist: {
				partition: 'ada',
				key: 'a session secret of at least sixteen bytes',
				storage: memoryStorage(),
			},
		});
		store.read(search, { q: 'fern' }).subscribe(() => {})();
		await quiet(30);
		expect(server.calls).toHaveLength(0);

		// A prefetch that began with the lookup holds the load the lookup leads to.
		const fetched = store.prefetch(search, { q: 'moss' });
		const stop = store.read(search, { q: 'moss' }).subscribe(() => {});
		const request = await server.call(0);
		expect(request.input).toEqual({ q: 'moss' });
		stop();
		expect(request.signal.aborted).toBe(false);
		request.finish(shelf(['Moss Field Guide']));
		await fetched;
		expect(titles(store.read(search, { q: 'moss' }))).toEqual(['Moss Field Guide']);
	});
});

describe('octane/data progressive reads through a shared owner', () => {
	const closers: Array<() => void> = [];
	afterEach(() => {
		for (const close of closers.splice(0)) close();
	});

	/** An owner over `transport`, and `count` tabs sharing it; with `local`, the last is of another build. */
	function tabs(transport: Transport, count: number, local?: Transport): DataStore[] {
		const owner = createDataOwner({ transport });
		return Array.from({ length: count }, (_, index) => {
			const channel = new MessageChannel();
			owner.connect(channel.port1);
			const other = local !== undefined && index === count - 1;
			const store = createReplica(channel.port2, {
				transport: other
					? local
					: () => Promise.reject(new Error('this tab did not share its owner')),
				contracts: other ? [search] : [search, lookup],
			});
			closers.push(() => {
				void store.retire();
				channel.port1.close();
				channel.port2.close();
			});
			return store;
		});
	}

	it('shows a preview in each tab waiting on the read, and in one that joins after it', async () => {
		const server = catalog();
		const [first, second] = tabs(server.transport, 2);
		const one = first!.read(search, { q: 'fern' });
		one.subscribe(() => {});
		const request = await server.call(0);
		request.preview(shelf(['Fern Atlas']));
		await vi.waitFor(() => expect(titles(one)).toEqual(['Fern Atlas']));

		// The second tab joins the request in flight, and starts from its newest preview.
		const two = second!.read(search, { q: 'fern' });
		two.subscribe(() => {});
		await vi.waitFor(() => expect(titles(two)).toEqual(['Fern Atlas']));
		expect(two.getSnapshot().preview).toBe(true);

		request.preview(shelf(['Fern Atlas', 'Fern Gardens']));
		await vi.waitFor(() => {
			expect(titles(one)).toEqual(['Fern Atlas', 'Fern Gardens']);
			expect(titles(two)).toEqual(['Fern Atlas', 'Fern Gardens']);
		});

		request.finish(shelf(['Fern Atlas', 'Fern Gardens', 'Tree Ferns']));
		await Promise.all([loaded(one), loaded(two)]);
		expect(titles(two)).toEqual(['Fern Atlas', 'Fern Gardens', 'Tree Ferns']);
		expect(server.calls).toHaveLength(1);
	});

	it('keeps the owner’s request while one tab waits on it, and stops it when the last lets go', async () => {
		const server = catalog();
		const [first, second] = tabs(server.transport, 2);
		const one = first!.read(search, { q: 'fern' });
		const two = second!.read(search, { q: 'fern' });
		const stopOne = one.subscribe(() => {});
		const request = await server.call(0);
		const stopTwo = two.subscribe(() => {});
		request.preview(shelf(['Fern Atlas']));
		await vi.waitFor(() => expect(titles(two)).toEqual(['Fern Atlas']));

		stopOne();
		request.preview(shelf(['Fern Atlas', 'Fern Gardens']));
		await vi.waitFor(() => expect(titles(two)).toEqual(['Fern Atlas', 'Fern Gardens']));
		expect(request.signal.aborted).toBe(false);
		// The tab that let go shows nothing of the request it left.
		expect(one.getSnapshot()).toMatchObject({ status: 'pending', preview: false });

		stopTwo();
		await vi.waitFor(() => expect(request.signal.aborted).toBe(true));
		expect(server.calls).toHaveLength(1);

		one.subscribe(() => {});
		(await server.call(1)).finish(shelf(['Fern Atlas', 'Tree Ferns']));
		await loaded(one);
		expect(titles(one)).toEqual(['Fern Atlas', 'Tree Ferns']);
	});

	it('gives a tab that asks next a request of its own, not one that was stopped', async () => {
		// This server carries on with a request it was told to stop.
		const server = catalog(true);
		const [first, second] = tabs(server.transport, 2);
		const stop = first!.read(search, { q: 'fern' }).subscribe(() => {});
		const request = await server.call(0);
		stop();
		await vi.waitFor(() => expect(request.signal.aborted).toBe(true));

		const two = second!.read(search, { q: 'fern' });
		two.subscribe(() => {});
		(await server.call(1)).finish(shelf(['Fern Atlas']));
		await loaded(two);
		expect(titles(two)).toEqual(['Fern Atlas']);
	});

	it('asks the owner for nothing when a read is let go before its request is sent', async () => {
		const server = catalog();
		const [only] = tabs(server.transport, 1);
		only!.read(search, { q: 'fern' }).subscribe(() => {})();
		await quiet(30);
		expect(server.calls).toHaveLength(0);
	});

	it('shows previews and stops loads through its own transport once the owner refuses the tab', async () => {
		const server = catalog();
		const local = catalog();
		// The first tab's build sets the owner's contracts; the second is of another build.
		const [, other] = tabs(server.transport, 2, local.transport);
		const found = other!.read(search, { q: 'fern' });
		const stop = found.subscribe(() => {});
		const request = await local.call(0);
		request.preview(shelf(['Fern Atlas']));
		expect(titles(found)).toEqual(['Fern Atlas']);
		stop();
		expect(request.signal.aborted).toBe(true);
	});

	it('stops the owner’s request for any read once the tab that asked replaces its load', async () => {
		const server = catalog();
		const [only] = tabs(server.transport, 1);
		const found = only!.read(lookup, { q: 'fern' });
		found.subscribe(() => {});
		const request = await server.call(0);

		const reloading = found.refresh();
		await vi.waitFor(() => expect(request.signal.aborted).toBe(true));
		(await server.call(1)).finish(shelf(['Fern Atlas']));
		await reloading;
		expect(titles(found)).toEqual(['Fern Atlas']);
	});
});

describe('octane/data cursor pages', () => {
	/** A store whose list of `fern` has its first page, `Fern Atlas` and `Fern Gardens`, then cursor `B`. */
	async function firstPage(contract = search) {
		const server = catalog();
		const store = createDataStore({ transport: server.transport });
		const list = pages(store, contract, { q: 'fern' }, byCursor);
		const seen: Array<string[] | undefined> = [];
		const stop = list.subscribe(() => seen.push(titles(list)));
		(await server.call(0)).finish(shelf(['Fern Atlas', 'Fern Gardens'], 'B'));
		await loaded(list);
		return { server, store, list, seen, stop };
	}

	it('loads nothing for a snapshot, and keeps the same rows while only loading status changes', async () => {
		const server = catalog();
		const store = createDataStore({ transport: server.transport });
		const list = pages(store, search, { q: 'fern' }, byCursor);
		expect(pages(store, search, { q: 'fern' }, byCursor)).toBe(list);
		expect(list.getSnapshot()).toMatchObject({ status: 'pending', more: false });
		await list.loadMore();
		await quiet();
		expect(server.calls).toHaveLength(0);

		list.subscribe(() => {});
		(await server.call(0)).finish(shelf(['Fern Atlas', 'Fern Gardens'], 'B'));
		await loaded(list);
		const before = list.getSnapshot();
		expect(before).toMatchObject({ more: true, loadingMore: false });

		void list.loadMore();
		const loading = list.getSnapshot();
		expect(loading).not.toBe(before);
		expect(loading.loadingMore).toBe(true);
		expect(loading.value).toBe(before.value);

		(await server.call(1)).finish(shelf(['Tree Ferns']));
		await vi.waitFor(() => expect(list.getSnapshot().loadingMore).toBe(false));
		expect(list.getSnapshot().value).not.toBe(before.value);
		expect(titles(list)).toEqual(['Fern Atlas', 'Fern Gardens', 'Tree Ferns']);
		expect(list.getSnapshot().more).toBe(false);
	});

	it('joins repeated loads of the next page, shows its preview, and retries it at the same cursor', async () => {
		const { server, list } = await firstPage();
		void list.loadMore();
		let joined = false;
		void list
			.getSnapshot()
			.loadMore()
			.then(() => (joined = true));
		const second = await server.call(1);
		expect(second.input).toEqual({ q: 'fern', after: 'B' });
		await quiet();
		expect(joined).toBe(false);

		second.preview(shelf(['Tree Ferns']));
		expect(titles(list)).toEqual(['Fern Atlas', 'Fern Gardens', 'Tree Ferns']);
		expect(list.getSnapshot()).toMatchObject({ preview: true, loadingMore: true, more: false });

		second.fail();
		await vi.waitFor(() => expect(joined).toBe(true));
		expect(list.getSnapshot().error).toBeInstanceOf(Error);
		expect(titles(list)).toEqual(['Fern Atlas', 'Fern Gardens']);
		expect(list.getSnapshot()).toMatchObject({
			status: 'ready',
			preview: false,
			loadingMore: false,
			more: true,
		});
		// Only one request was made for the two calls.
		await quiet();
		expect(server.calls).toHaveLength(2);

		const retried = list.loadMore();
		const again = await server.call(2);
		expect(again.input).toEqual({ q: 'fern', after: 'B' });
		again.finish(shelf(['Tree Ferns', 'Water Ferns']));
		await retried;
		expect(titles(list)).toEqual(['Fern Atlas', 'Fern Gardens', 'Tree Ferns', 'Water Ferns']);
		expect(list.getSnapshot().error).toBeUndefined();
	});

	it.each([false, true])('joins a retry of the first page (second page shown: %s)', async (two) => {
		const server = catalog();
		const store = createDataStore({ transport: server.transport });
		const input = { q: 'fern' };
		const list = pages(store, search, input, byCursor);
		try {
			if (two) {
				await store.publish(search, input, shelf(['First'], 'B'));
				await store.publish(search, { ...input, after: 'B' }, shelf(['Second'], 'C'));
			}
			list.subscribe(() => {
				// A subscriber can retry immediately, while the store is still reporting the failure.
				if (list.getSnapshot().status === 'error') void list.loadMore();
			});
			if (two) {
				await list.loadMore();
				await store.forget(search, input);
				void store.read(search, input).refresh();
			}
			(await server.call(0)).fail();
			await vi.waitFor(() => expect(list.getSnapshot().error).toBeInstanceOf(Error));
			if (two) void list.loadMore();
			const request = await server.call(1);
			if (two) request.preview(shelf(['Preview'], 'B'));
			const done = vi.fn(() => titles(list));
			const joined = list.loadMore().then(done);
			await quiet();
			expect(done).not.toHaveBeenCalled();
			expect(server.calls.map((call) => call.input)).toEqual([input, input]);
			request.finish(shelf(['First'], 'B'));
			expect(await joined).toEqual(two ? ['First', 'Second'] : ['First']);
		} finally {
			await store.dispose();
		}
	});

	it('loads the next page while a confirmed page refreshes after a failure', async () => {
		const server = catalog();
		const store = createDataStore({ transport: server.transport });
		const input = { q: 'fern' };
		const list = pages(store, search, input, byCursor);
		try {
			list.subscribe(() => {});
			(await server.call(0)).fail();
			await vi.waitFor(() => expect(list.getSnapshot().status).toBe('error'));
			const retry = list.loadMore();
			(await server.call(1)).finish(shelf(['First'], 'B'));
			await retry;

			const first = store.read(search, input);
			const failed = first.refresh();
			(await server.call(2)).fail();
			await failed;
			const refresh = first.refresh();
			const more = list.loadMore();
			(await server.call(4)).finish(shelf(['Second']));
			await more;
			expect(titles(list)).toEqual(['First', 'Second']);
			(await server.call(3)).finish(shelf(['Updated'], 'B'));
			await refresh;
		} finally {
			await store.dispose();
		}
	});

	it('joins the retry of the first failed page before retrying another', async () => {
		const { server, store, list } = await firstPage();
		try {
			const more = list.loadMore();
			(await server.call(1)).fail();
			await more;
			const input = { q: 'fern' };
			await store.forget(search, input);
			const failed = store.read(search, input).refresh();
			(await server.call(2)).fail();
			await failed;

			let joined: Promise<string[] | undefined> | undefined;
			const stop = list.subscribe(() => {
				stop();
				joined = list.loadMore().then(() => titles(list));
			});
			const retry = list.loadMore();
			const first = await server.call(3);
			await quiet();
			expect(server.calls.slice(3).map((call) => call.input)).toEqual([input]);
			first.finish(shelf(['First'], 'B'));
			await retry;
			expect(await joined).toEqual(['First']);
			const next = list.loadMore();
			(await server.call(4)).finish(shelf(['Second']));
			await next;
			expect(titles(list)).toEqual(['First', 'Second']);
		} finally {
			await store.dispose();
		}
	});

	it.each(['pending', 'failed'])(
		'keeps loading the %s second page after the first is forgotten',
		async (state) => {
			const { server, store, list } = await firstPage();
			try {
				const more = list.loadMore();
				const second = await server.call(1);
				if (state === 'failed') {
					second.fail();
					await more;
				}
				await store.forget(search, { q: 'fern' });
				const done = vi.fn(() => titles(list));
				const joined = list.loadMore().then(done);
				const request = state === 'failed' ? await server.call(2) : second;
				await quiet();
				expect(done).not.toHaveBeenCalled();
				expect(server.calls.slice(1).map((call) => call.input.after)).toEqual(
					state === 'failed' ? ['B', 'B'] : ['B'],
				);
				request.finish(shelf(['Tree Ferns']));
				expect(await joined).toEqual(['Tree Ferns']);
			} finally {
				await store.dispose();
			}
		},
	);

	it('goes on past an empty page with a new cursor, and stops at one it has followed', async () => {
		const { server, list } = await firstPage();
		const empty = list.loadMore();
		(await server.call(1)).finish(shelf([], 'C'));
		await empty;
		expect(titles(list)).toEqual(['Fern Atlas', 'Fern Gardens']);
		expect(list.getSnapshot().more).toBe(true);

		const third = list.loadMore();
		const request = await server.call(2);
		expect(request.input).toEqual({ q: 'fern', after: 'C' });
		request.finish(shelf(['Tree Ferns'], 'B'));
		await third;
		expect(titles(list)).toEqual(['Fern Atlas', 'Fern Gardens', 'Tree Ferns']);
		expect(list.getSnapshot().more).toBe(false);
		await list.loadMore();
		expect(server.calls).toHaveLength(3);
	});

	it('follows the cursors a refresh returns, and replaces the list once every page is confirmed', async () => {
		const { server, store, list, seen } = await firstPage();
		const more = list.loadMore();
		(await server.call(1)).finish(shelf(['Tree Ferns']));
		await more;
		const old = ['Fern Atlas', 'Fern Gardens', 'Tree Ferns'];
		expect(titles(list)).toEqual(old);

		seen.length = 0;
		const refreshed = list.refresh();
		expect(list.getSnapshot()).toMatchObject({ refreshing: true });
		// The first page now ends at another cursor.
		(await server.call(2)).finish(shelf(['Bracken', 'Fern Atlas'], 'C'));
		const replacement = await server.call(3);
		expect(replacement.input).toEqual({ q: 'fern', after: 'C' });
		expect(titles(list)).toEqual(old);
		expect(list.getSnapshot().refreshing).toBe(true);

		// The page that replaces the second fails: the list stays, and can be asked again.
		replacement.fail();
		await refreshed;
		expect(titles(list)).toEqual(old);
		expect(list.getSnapshot()).toMatchObject({ refreshing: false, more: true });
		expect(list.getSnapshot().error).toBeInstanceOf(Error);

		const retried = list.loadMore();
		const again = await server.call(4);
		expect(again.input).toEqual({ q: 'fern', after: 'C' });
		expect(titles(list)).toEqual(old);
		// It reads as many pages as the list showed, though another follows them.
		again.finish(shelf(['Fern Gardens', 'Water Ferns'], 'D'));
		await retried;
		const replaced = ['Bracken', 'Fern Atlas', 'Fern Gardens', 'Water Ferns'];
		expect(titles(list)).toEqual(replaced);
		expect(list.getSnapshot()).toMatchObject({ refreshing: false, error: undefined, more: true });
		// No reader saw a list that mixed the old pages with the new.
		expect(new Set(seen.map((rows) => rows!.join()))).toEqual(
			new Set([old.join(), replaced.join()]),
		);
		await quiet();
		expect(server.calls).toHaveLength(5);

		// The list still observes the page it kept, which reloads with the page after it.
		store.invalidate(['catalog']);
		const kept = await server.call(5);
		expect(kept.input).toEqual({ q: 'fern' });
		kept.finish(shelf(['Bracken', 'Fern Almanac'], 'C'));
		(await server.call(6)).finish(shelf(['Fern Gardens', 'Water Ferns'], 'D'));
		await vi.waitFor(() => expect(titles(list)).toContain('Fern Almanac'));
	});

	it('keeps the list when its first page fails to refresh, and reads that page again', async () => {
		const { server, list } = await firstPage();
		const more = list.loadMore();
		(await server.call(1)).finish(shelf(['Tree Ferns']));
		await more;
		const old = ['Fern Atlas', 'Fern Gardens', 'Tree Ferns'];

		const refreshed = list.refresh();
		(await server.call(2)).fail();
		await refreshed;
		expect(titles(list)).toEqual(old);
		expect(list.getSnapshot()).toMatchObject({ refreshing: false, more: true });
		expect(list.getSnapshot().error).toBeInstanceOf(Error);
		// The pages after it wait for the page that names them.
		await quiet();
		expect(server.calls).toHaveLength(3);

		const retried = list.loadMore();
		const again = await server.call(3);
		expect(again.input).toEqual({ q: 'fern' });
		again.finish(shelf(['Bracken'], 'B'));
		(await server.call(4)).finish(shelf(['Tree Ferns']));
		await retried;
		expect(titles(list)).toEqual(['Bracken', 'Tree Ferns']);
		expect(list.getSnapshot().error).toBeUndefined();
	});

	it('joins a refresh and its retry from the notification that starts each one', async () => {
		const { server, store, list } = await firstPage();
		try {
			const more = list.loadMore();
			(await server.call(1)).finish(shelf(['Tree Ferns']));
			await more;
			const done = vi.fn(() => ({ rows: titles(list), error: list.getSnapshot().error }));
			let joined: Promise<ReturnType<typeof done>> | undefined;
			let join = true;
			list.subscribe(() => {
				if (!join || !list.getSnapshot().refreshing) return;
				join = false;
				joined = list.loadMore().then(done);
			});

			const refresh = list.refresh().then(done);
			(await server.call(2)).finish(shelf(['Bracken'], 'B'));
			const replacement = await server.call(3);
			await quiet();
			expect(done).not.toHaveBeenCalled();
			expect(replacement.input.after).toBe('B');
			replacement.fail();
			const failed = {
				rows: ['Fern Atlas', 'Fern Gardens', 'Tree Ferns'],
				error: expect.any(Error),
			};
			expect(await Promise.all([refresh, joined])).toEqual([failed, failed]);

			done.mockClear();
			join = true;
			const retry = list.loadMore().then(done);
			const request = await server.call(4);
			await quiet();
			expect(done).not.toHaveBeenCalled();
			request.finish(shelf(['Club Moss']));
			const ready = { rows: ['Bracken', 'Club Moss'], error: undefined };
			expect(await Promise.all([retry, joined])).toEqual([ready, ready]);
		} finally {
			await store.dispose();
		}
	});

	it.each([
		['refresh', 'dispose'],
		['loadMore', 'retire'],
		['refresh', 'forget'],
		['refresh', 'publish'],
	] as const)('settles %s when a subscriber calls %s as it starts', async (start, action) => {
		const { server, store, list } = await firstPage();
		try {
			if (start === 'loadMore') {
				const refresh = list.refresh();
				(await server.call(1)).fail();
				await refresh;
			}
			const input = { q: 'fern' };
			let joined: Promise<void> | undefined;
			let change: Promise<void> | undefined;
			const stop = list.subscribe(() => {
				if (!list.getSnapshot().refreshing) return;
				stop();
				joined = list.loadMore();
				if (action === 'publish') change = store.publish(search, input, shelf(['Published']));
				else if (action === 'forget') change = store.forget(search, input);
				else change = store[action]();
			});
			const pending = list[start]();
			await Promise.all([pending, joined, change]);
			expect(server.calls).toHaveLength(start === 'loadMore' ? 2 : 1);
			if (action === 'publish') expect(titles(list)).toEqual(['Published']);
			else expect(store.read(search, input).getSnapshot().status).toBe('pending');
		} finally {
			await store.dispose();
		}
	});

	it.each(['refresh', 'loadMore'] as const)(
		'rejects callers together when a subscriber throws as %s starts',
		async (start) => {
			const { server, store, list } = await firstPage();
			try {
				const refresh = list.refresh();
				(await server.call(1)).fail();
				await refresh;
				const failed = list.getSnapshot().error;
				const error = new Error('reader threw');
				let joined: Promise<unknown> | undefined;
				const stop = list.subscribe(() => {
					if (!list.getSnapshot().refreshing) return;
					joined = list.loadMore().catch((reason) => reason);
					throw error;
				});
				await expect(list[start]()).rejects.toBe(error);
				expect(await joined).toBe(error);
				stop();
				expect(list.getSnapshot()).toMatchObject({ refreshing: false, error: failed });
				if (start === 'loadMore') expect(server.calls).toHaveLength(2);
				const retry = list.loadMore();
				(await server.call(2)).finish(shelf(['Bracken']));
				await retry;
				expect(titles(list)).toEqual(['Bracken']);
			} finally {
				await store.dispose();
			}
		},
	);

	it('joins a live retry of a replacement and waits through invalidation', async () => {
		const books = read({
			name: 'catalog.books',
			input: query,
			output: search.output,
			tags: (input) => [input.after ?? 'first'],
		});
		const { server, store, list } = await firstPage(books);
		try {
			const more = list.loadMore();
			(await server.call(1)).finish(shelf(['Tree Ferns']));
			await more;
			const refresh = list.refresh();
			(await server.call(2)).finish(shelf(['Bracken'], 'C'));
			(await server.call(3)).fail();
			await refresh;

			const outside = store.prefetch(books, { q: 'fern', after: 'C' });
			const request = await server.call(4);
			const retry = list.loadMore().then(() => titles(list));
			expect(request.signal.aborted).toBe(false);
			store.invalidate(['C']);
			expect(request.signal.aborted).toBe(true);
			(await server.call(5)).finish(shelf(['Club Moss']));
			expect(await retry).toEqual(['Bracken', 'Club Moss']);
			await outside;
		} finally {
			await store.dispose();
		}
	});

	it('shows a preview of the page being added only, not of an earlier page that loads again', async () => {
		const { server, store, list } = await firstPage();
		const more = list.loadMore();
		(await server.call(1)).finish(shelf(['Tree Ferns']));
		await more;

		// The first page loses its value and loads again; the page after it is still current.
		await store.forget(search, { q: 'fern' });
		expect(titles(list)).toEqual(['Tree Ferns']);
		const reloading = store.read(search, { q: 'fern' }).refresh();
		(await server.call(2)).preview(shelf(['Bracken']));
		expect(titles(list)).toEqual(['Tree Ferns']);
		expect(list.getSnapshot()).toMatchObject({ status: 'ready', preview: false, refreshing: true });

		server.calls[2]!.finish(shelf(['Fern Atlas', 'Fern Gardens'], 'B'));
		await reloading;
		expect(titles(list)).toEqual(['Fern Atlas', 'Fern Gardens', 'Tree Ferns']);

		// With no page left to show, an earlier page's preview does not make the list ready.
		await store.forget(search, { q: 'fern' });
		await store.forget(search, { q: 'fern', after: 'B' });
		void store.read(search, { q: 'fern' }).refresh();
		(await server.call(3)).preview(shelf(['Bracken']));
		expect(list.getSnapshot()).toMatchObject({ status: 'pending', value: undefined });
	});

	it('follows again when a page names another next page while its replacement loads', async () => {
		const { server, store, list, seen } = await firstPage();
		const more = list.loadMore();
		(await server.call(1)).finish(shelf(['Tree Ferns']));
		await more;
		seen.length = 0;

		const refreshed = list.refresh();
		(await server.call(2)).finish(shelf(['Bracken'], 'C'));
		const replacement = await server.call(3);
		expect(replacement.input).toEqual({ q: 'fern', after: 'C' });
		// The first page changes again before the page it named arrives.
		const again = store.read(search, { q: 'fern' }).refresh();
		(await server.call(4)).finish(shelf(['Bracken', 'Club Moss'], 'D'));
		await again;
		const completion = store.prefetch(search, replacement.input);
		replacement.finish(shelf(['Overtaken']));
		await completion;
		const old = ['Fern Atlas', 'Fern Gardens', 'Tree Ferns'];
		expect(titles(list)).toEqual(old);
		await refreshed;

		const last = await server.call(5);
		expect(last.input).toEqual({ q: 'fern', after: 'D' });
		expect(titles(list)).toEqual(old);
		last.finish(shelf(['Deer Fern']));
		await vi.waitFor(() => expect(titles(list)).toEqual(['Bracken', 'Club Moss', 'Deer Fern']));
		// The page the first page no longer names was never shown.
		expect(seen.some((rows) => rows?.includes('Overtaken'))).toBe(false);
	});

	it.each(['before', 'after'])(
		'follows the latest cursor when a replacement fails %s the cursor changes again',
		async (when) => {
			const { server, store, list } = await firstPage();
			try {
				const more = list.loadMore();
				(await server.call(1)).finish(shelf(['Tree Ferns']));
				await more;
				const old = titles(list);
				const refresh = list.refresh();
				(await server.call(2)).finish(shelf(['Bracken'], 'C'));
				const obsolete = await server.call(3);
				const change = () => store.publish(search, { q: 'fern' }, shelf(['Club Moss'], 'D'));
				if (when === 'after') await change();
				obsolete.fail();
				await refresh;
				if (when === 'before') {
					expect(list.getSnapshot().error).toBeInstanceOf(Error);
					await change();
				}

				let latest = await server.call(4);
				expect(latest.input.after).toBe('D');
				expect(titles(list)).toEqual(old);
				expect(list.getSnapshot()).toMatchObject({ refreshing: true, error: undefined });
				if (when === 'after') {
					latest.fail();
					await vi.waitFor(() =>
						expect(list.getSnapshot()).toMatchObject({
							refreshing: false,
							error: expect.any(Error),
						}),
					);
					void list.loadMore();
					latest = await server.call(5);
					expect(latest.input.after).toBe('D');
				}
				latest.finish(shelf(['Deer Fern']));
				await vi.waitFor(() => expect(titles(list)).toEqual(['Club Moss', 'Deer Fern']));
			} finally {
				await store.dispose();
			}
		},
	);

	it.each(['notification', 'pending', 'joined'])(
		'continues recovery from an obsolete failure only while needed (%s)',
		async (leave) => {
			const books = { ...settledSearch, cancel: true };
			const { server, store, list, stop } = await firstPage(books);
			try {
				const input = { q: 'fern' };
				await store.publish(books, { ...input, after: 'B' }, shelf(['Second'], 'C'));
				await store.publish(books, { ...input, after: 'C' }, shelf(['Third']));
				await list.loadMore();
				await list.loadMore();
				const old = titles(list);
				await store.publish(books, input, shelf(['Overtaken'], 'D'));
				const obsolete = await server.call(1);
				await store.publish(books, input, shelf(['New'], 'E'));
				if (leave === 'notification') {
					const leaveNow = list.subscribe(() => {
						stop();
						leaveNow();
					});
				}
				obsolete.fail();
				let joined: Promise<void> | undefined;
				if (leave !== 'notification') {
					const pending = await server.call(2);
					if (leave === 'joined') joined = list.loadMore();
					stop();
					pending.finish(shelf(['Next'], 'F'));
				}
				if (!joined) {
					await quiet();
					expect(server.calls.slice(2).map((call) => call.input.after)).toEqual(
						leave === 'notification' ? [] : ['E'],
					);
					expect(titles(list)).toEqual(old);
					expect(list.getSnapshot().refreshing).toBe(false);
					list.subscribe(() => {});
					if (leave === 'notification') (await server.call(2)).finish(shelf(['Next'], 'F'));
				}
				const last = await server.call(3);
				expect(last.input.after).toBe('F');
				last.finish(shelf(['Last']));
				await joined;
				await vi.waitFor(() => expect(titles(list)).toEqual(['New', 'Next', 'Last']));
			} finally {
				await store.dispose();
			}
		},
	);

	it('follows a page that moved earlier in a failed replacement', async () => {
		const { server, store, list } = await firstPage(settledSearch);
		const third = { q: 'fern', after: 'C' };
		try {
			await store.publish(settledSearch, { q: 'fern', after: 'B' }, shelf(['Tree Ferns'], 'C'));
			await store.publish(settledSearch, third, shelf(['Club Moss'], 'F'));
			await list.loadMore();
			await list.loadMore();
			await store.publish(settledSearch, { q: 'fern' }, shelf(['Bracken'], 'C'));
			const failed = list.loadMore();
			(await server.call(1)).fail();
			await failed;
			expect(list.getSnapshot().error).toBeInstanceOf(Error);

			await store.publish(settledSearch, third, shelf(['Deer Fern']));
			await vi.waitFor(() => expect(titles(list)).toEqual(['Bracken', 'Deer Fern']));
			expect(list.getSnapshot().error).toBeUndefined();
		} finally {
			await store.dispose();
		}
	});

	it.each([
		{ resume: 'subscribe', next: 'D' },
		{ resume: 'loadMore', next: 'D' },
		{ resume: 'subscribe', next: null },
	])(
		'waits for $resume to follow $next after an unobserved replacement fails',
		async ({ resume, next }) => {
			const { server, store, list, stop } = await firstPage(settledSearch);
			try {
				const more = list.loadMore();
				(await server.call(1)).finish(shelf(['Tree Ferns']));
				await more;
				await store.publish(settledSearch, { q: 'fern' }, shelf(['Bracken'], 'C'));
				const obsolete = await server.call(2);
				const pending = list.loadMore();
				await store.publish(settledSearch, { q: 'fern' }, shelf(['Club Moss'], next));
				stop();
				obsolete.fail();
				await pending;
				expect(server.calls.some((call) => call.input.after === 'D')).toBe(false);

				let seen: string[] | undefined;
				if (resume === 'subscribe') list.subscribe(() => (seen = titles(list)));
				else void list.loadMore();
				if (!next) {
					await vi.waitFor(() => expect(seen).toEqual(['Club Moss']));
					await store.publish(settledSearch, { q: 'fern' }, shelf(['Bracken']));
					expect(seen).toEqual(['Bracken']);
					return;
				}
				const latest = await server.call(3);
				expect(latest.input.after).toBe('D');
				latest.finish(shelf(['Deer Fern']));
				await vi.waitFor(() => expect(titles(list)).toEqual(['Club Moss', 'Deer Fern']));
			} finally {
				await store.dispose();
			}
		},
	);

	it.each([false, true])(
		'keeps the pending page for an earlier reader when the cursor changes (preview: %s)',
		async (preview) => {
			const server = catalog();
			const store = createDataStore({ transport: server.transport });
			const input = { q: 'fern' };
			try {
				await store.publish(settledSearch, input, shelf(['First'], 'B'));
				const list = pages(store, settledSearch, input, byCursor);
				let seen: ReturnType<typeof list.getSnapshot> | undefined;
				store.read(settledSearch, input).subscribe(() => {
					seen = list.getSnapshot();
				});
				list.subscribe(() => {});
				const more = list.loadMore();
				const second = await server.call(0);
				if (preview) second.preview(shelf(['Preview']));
				const displayed = {
					value: shelf(preview ? ['First', 'Preview'] : ['First']).books,
					preview,
					loadingMore: true,
				};
				expect(list.getSnapshot()).toMatchObject(displayed);

				await store.publish(settledSearch, input, shelf(['New'], 'C'));
				expect(seen).toMatchObject(displayed);
				const joined = list.loadMore();
				(await server.call(1)).fail();
				await joined;
				expect(list.getSnapshot()).toMatchObject({ ...displayed, error: expect.any(Error) });
				second.finish(shelf(['Second']));
				await more;
				const retry = list.loadMore();
				(await server.call(2)).finish(shelf(['Third']));
				await retry;
				expect(titles(list)).toEqual(['New', 'Third']);
				expect(list.getSnapshot().preview).toBe(false);
			} finally {
				await store.dispose();
			}
		},
	);

	it('hides the rows held for a failed replacement when the store retires', async () => {
		const { server, store, list, stop } = await firstPage(settledSearch);
		stop();
		const refresh = list.refresh();
		(await server.call(1)).fail();
		await refresh;
		expect(titles(list)).toEqual(['Fern Atlas', 'Fern Gardens']);
		await store.retire();
		const hidden = list.getSnapshot();
		expect(hidden).toMatchObject({ status: 'pending', value: undefined, error: undefined });
		expect(list.getSnapshot()).toBe(hidden);
	});

	it('follows a cursor that changed while nothing observed the list', async () => {
		const { server, store, list, stop } = await firstPage(settledSearch);
		const more = list.loadMore();
		(await server.call(1)).finish(shelf(['Tree Ferns']));
		await more;
		stop();

		const reloaded = store.read(settledSearch, { q: 'fern' }).refresh();
		(await server.call(2)).finish(shelf(['Bracken', 'Fern Atlas'], 'C'));
		await reloaded;

		list.subscribe(() => {});
		const replacement = await server.call(3);
		expect(replacement.input).toEqual({ q: 'fern', after: 'C' });
		replacement.finish(shelf(['Fern Gardens']));
		await vi.waitFor(() => expect(titles(list)).toEqual(['Bracken', 'Fern Atlas', 'Fern Gardens']));
	});

	it('follows a new cursor when a page reloads on its own, and lets go of the page it replaces', async () => {
		const { server, store, list } = await firstPage();
		const more = list.loadMore();
		(await server.call(1)).finish(shelf(['Tree Ferns']));
		await more;
		const old = ['Fern Atlas', 'Fern Gardens', 'Tree Ferns'];

		// Both pages reload where they are; the first comes back naming another next page.
		store.invalidate(['catalog']);
		const first = await server.call(2);
		const second = await server.call(3);
		expect(second.input).toEqual({ q: 'fern', after: 'B' });
		expect(titles(list)).toEqual(old);
		first.finish(shelf(['Bracken', 'Fern Atlas'], 'C'));
		const replacement = await server.call(4);
		expect(replacement.input).toEqual({ q: 'fern', after: 'C' });
		expect(titles(list)).toEqual(old);

		replacement.finish(shelf(['Fern Gardens']));
		await vi.waitFor(() => expect(titles(list)).toEqual(['Bracken', 'Fern Atlas', 'Fern Gardens']));
		// The page the list no longer shows has no one to load for.
		expect(second.signal.aborted).toBe(true);
	});

	it('lets go of the next page’s load when nothing observes the list', async () => {
		const { server, list, stop } = await firstPage();
		const more = list.loadMore();
		const second = await server.call(1);
		stop();
		expect(second.signal.aborted).toBe(true);
		await more;
		expect(titles(list)).toEqual(['Fern Atlas', 'Fern Gardens']);
	});

	it('lets go when the last subscriber leaves as the next page starts', async () => {
		const { server, store, list, stop } = await firstPage();
		const leave = list.subscribe(() => {
			if (!list.getSnapshot().loadingMore) return;
			stop();
			leave();
		});
		try {
			const more = list.loadMore();
			await quiet();
			expect(server.calls.slice(1).some((call) => !call.signal.aborted)).toBe(false);
			await more;
		} finally {
			await store.dispose();
		}
	});

	it('keeps the next page loading for a caller that waits on it, where the read does not cancel', async () => {
		const { server, list, stop } = await firstPage(lookup);
		const more = list.loadMore();
		const second = await server.call(1);
		stop();
		expect(second.signal.aborted).toBe(false);
		second.finish(shelf(['Tree Ferns']));
		await more;
		expect(titles(list)).toEqual(['Fern Atlas', 'Fern Gardens', 'Tree Ferns']);
	});
});
