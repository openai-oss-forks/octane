/**
 * One owner for several replicas, as one SharedWorker serves several tabs.
 * Every tab sees the same values, the same pending edits and the same
 * rollbacks, and the owner makes each request and holds each feed once.
 */
import * as devalue from 'devalue';
import { IDBFactory } from 'fake-indexeddb';
import { postHostTask } from '../src/host-task.js';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import {
	contractIdentity,
	createDataOwner,
	createDataStore,
	createReplica,
	view,
	DataRetiredError,
	DataUncertainError,
	listen,
	memoryStorage,
	read,
	serveDataOwner,
	sharedOwner,
	feed,
	write,
	type DataOwner,
	type DataReply,
	type DataStore,
	type FeedFrame,
	type Listener,
	type OwnerPort,
	type PersistOptions,
	type Read,
	type ReadHandle,
	type StandardSchema,
	type Transport,
} from '../src/data/index.js';
import {
	addTodo,
	createServer,
	removeTodo,
	schema,
	setDone,
	todoChanges,
	Todo,
	todoPages,
	todos,
	type TodoItem,
} from './_data-todos.js';

const closers: Array<() => void> = [];
afterEach(() => {
	for (const close of closers.splice(0)) close();
});

/** Check what survives a restart without writing the probe's access times into the shared cache. */
async function savedSnapshot<I, O>(persist: PersistOptions, read: Read<I, O>, input: I) {
	const offline = createDataStore({
		persist: { ...persist, storage: { ...persist.storage, async commit() {} } },
		transport: async () => ({ ok: false, code: 'offline' }),
	});
	try {
		await offline.prefetch(read, input);
		return offline.read(read, input).getSnapshot();
	} finally {
		await offline.dispose();
	}
}

async function waitForSaved<I, O>(
	persist: PersistOptions,
	read: Read<I, O>,
	input: I,
	value: O,
	stale?: boolean,
) {
	await vi.waitFor(async () => {
		const snapshot = await savedSnapshot(persist, read, input);
		expect(snapshot.value).toEqual(value);
		if (stale !== undefined) expect(snapshot.stale).toBe(stale);
	});
}

/** Every contract the tabs use: a tab of a build with other contracts is refused. */
const contracts = [todos, todoPages, addTodo, setDone, removeTodo, todoChanges];
/** A tab falls back to its own transport only when it cannot share: here, that would be a bug. */
const unshared: Transport = () => Promise.reject(new Error('this tab did not share its owner'));
const unsharedListener: Listener = () => {
	throw new Error('this tab did not share its owner');
};
const replicaOptions = { transport: unshared, listen: unsharedListener, contracts };

function connectedTab(
	owner: DataOwner,
	options: Parameters<typeof createReplica>[1] = replicaOptions,
	wrap: (port: MessagePort, incoming: boolean) => OwnerPort = (port) => port,
) {
	const { port1, port2 } = new MessageChannel();
	owner.connect(wrap(port1, true));
	const store = createReplica(wrap(port2, false), options);
	closers.push(() => (void store.dispose(), port1.close(), port2.close()));
	return { store, port1, port2 };
}

/**
 * An owner over `transport`, and `count` replicas connected to it by message
 * channels. With `persist`, the owner keeps the account's cache there.
 */
function tabs(
	transport: Transport,
	count: number,
	feedListener?: Listener,
	persist?: PersistOptions,
): DataStore[] {
	const owner = createDataOwner({
		transport,
		listen: feedListener,
		persist: persist && (() => persist),
	});
	return Array.from({ length: count }, () => {
		const channel = new MessageChannel();
		owner.connect(channel.port1);
		const store = createReplica(channel.port2, { ...replicaOptions, persist });
		closers.push(() => {
			void store.retire();
			channel.port1.close();
			channel.port2.close();
		});
		return store;
	});
}

async function observed<T>(handle: ReadHandle<T>): Promise<() => T> {
	closers.push(handle.subscribe(() => {}));
	await vi.waitFor(() => expect(handle.getSnapshot().status).toBe('ready'));
	return () => handle.getSnapshot().value!;
}

const done = (list: () => TodoItem[]) => list()[0]!.done;
const writeCount = (log: string[]) => log.filter((entry) => entry.startsWith('setDone')).length;

/** Hold the bundled list while allowing other titles, including page seeds, to validate. */
function holdReef() {
	const release = Promise.withResolvers<void>();
	const output: StandardSchema<unknown, TodoItem[]> = {
		'~standard': {
			version: 1,
			vendor: 'test',
			validate(raw) {
				const value = raw as TodoItem[];
				return value[0]!.title === 'Reef' ? release.promise.then(() => ({ value })) : { value };
			},
		},
	};
	return { output, release: release.resolve };
}

describe('octane/data owner and replicas', () => {
	it.each(['addEventListener', 'start'])(
		'can retry a port after %s fails during setup',
		async (step) => {
			const server = createServer();
			const owner = createDataOwner({ transport: server.transport });
			const { port1, port2 } = new MessageChannel();
			closers.push(() => (port1.close(), port2.close()));
			const failure = new Error('port not ready');
			let ready = false;
			const port: OwnerPort = {
				addEventListener(type, listener) {
					if (!ready && step === 'addEventListener') throw failure;
					port1.addEventListener(type, listener);
				},
				start() {
					if (!ready) throw failure;
					port1.start();
				},
				postMessage: (message) => port1.postMessage(message),
			};
			expect(() => owner.connect(port)).toThrow(failure);
			ready = true;
			owner.connect(port);
			const store = createReplica(port2, replicaOptions);
			closers.push(() => void store.dispose());
			expect((await observed(store.read(todos)))()).toEqual(server.rows);
			await store.write(addTodo, { title: 'Lagoon' });
			expect(server.rows.map((row) => row.title)).toEqual(['Tides', 'Lagoon']);
		},
	);

	it('makes one request for a read two tabs load at once, and shows one tab’s reload in the other', async () => {
		const server = createServer();
		// A little latency, so the second tab asks while the first tab's read is in flight.
		const [first, second] = tabs(async (request, signal) => {
			await new Promise((resolve) => setTimeout(resolve, 30));
			return server.transport(request, signal);
		}, 2);
		const [one, two] = await Promise.all([
			observed(first!.read(todos, undefined)),
			observed(second!.read(todos, undefined)),
		]);
		expect(server.log).toEqual(['list']);

		server.rows[0]!.title = 'Atoll';
		await first!.read(todos, undefined).refresh();
		expect(one()[0]!.title).toBe('Atoll');
		await vi.waitFor(() => expect(two()[0]!.title).toBe('Atoll'));
		expect(server.log).toEqual(['list', 'list']);
	});

	it('keeps a newer value from another tab while validating a write’s bundled read', async () => {
		const server = createServer();
		const { output, release } = holdReef();
		const slow = { ...todos, output, fresh: Infinity };
		const [first, second] = tabs(server.transport, 2);
		const one = await observed(first!.read(slow));
		server.rows[0]!.title = 'Atoll';
		const two = await observed(second!.read(todos));
		// Both tabs have received the initial loads before the write starts.
		await vi.waitFor(() => expect(one()[0]!.title).toBe('Atoll'));
		try {
			server.rows[0]!.title = 'Reef';
			await first!.write(setDone, { id: 'a', done: true });
			await vi.waitFor(() => expect(two()[0]!.title).toBe('Reef'));
			const waiting = first!.prefetch(slow, undefined);
			server.rows[0]!.title = 'Lagoon';
			await second!.read(todos).refresh();
			await vi.waitFor(() => expect(one()[0]!.title).toBe('Lagoon'));
			await waiting;
		} finally {
			release();
		}
		await new Promise<void>((resolve) => postHostTask(resolve));
		expect(one()[0]!.title).toBe('Lagoon');
		expect(two()[0]!.title).toBe('Lagoon');
	});

	it('starts a fresh owner request when a new subscriber invalidates in the same turn', async () => {
		const server = createServer();
		const started = Promise.withResolvers<void>();
		const release = Promise.withResolvers<void>();
		const transport = vi.fn(server.transport).mockImplementationOnce(async (request, signal) => {
			const reply = await server.transport(request, signal);
			started.resolve();
			await release.promise;
			return reply;
		});
		const [first, second] = tabs(transport, 2);
		try {
			closers.push(first!.read(todos).subscribe(() => {}));
			await started.promise;
			server.rows[0]!.title = 'Atoll';
			const handle = second!.read({ ...todos, tags: ['books'] });
			closers.push(handle.subscribe(() => {}));
			second!.invalidate(['books']);
			await vi.waitFor(() => expect(handle.getSnapshot().value?.[0]?.title).toBe('Atoll'));
		} finally {
			release.resolve();
		}
	});

	it('replaces a cancelled receipt and keeps the outcome when the old request fails late', async () => {
		const receipt = read({
			name: 'receipt',
			tags: ['receipt'],
			input: schema<{ operationId: string }>(() => true),
			output: schema<{ applied: boolean }>(() => true),
		});
		const started = Promise.withResolvers<void>();
		const old = Promise.withResolvers<DataReply>();
		const transport = vi
			.fn<Transport>(async () => {
				throw new Error('offline');
			})
			.mockImplementationOnce(() => {
				started.resolve();
				return old.promise;
			})
			.mockResolvedValueOnce({ ok: true, value: { applied: true } });
		const [store] = tabs(transport, 1, undefined, {
			partition: 'ada',
			key: 'a session secret of at least sixteen bytes',
			storage: memoryStorage(),
			journal: { writes: [], receipt },
		});
		const handle = store!.read(receipt, { operationId: 'x' });
		try {
			const refresh = handle.refresh();
			await started.promise;
			store!.invalidate(['receipt']);
			await vi.waitFor(() => expect(handle.getSnapshot().value).toEqual({ applied: true }));
			await refresh;
			old.reject(new Error('cancelled'));
			await handle.refresh();
			expect(handle.getSnapshot()).toMatchObject({ value: { applied: true }, error: undefined });
		} finally {
			old.resolve({ ok: true, value: { applied: false } });
		}
	});

	it('does not join another tab’s older request after invalidation during restore', async () => {
		const server = createServer();
		const started = Promise.withResolvers<void>();
		const release = Promise.withResolvers<void>();
		const transport = vi.fn(server.transport).mockImplementationOnce(async (request, signal) => {
			const reply = await server.transport(request, signal);
			started.resolve();
			await release.promise;
			return reply;
		});
		const [first, second] = tabs(transport, 2, undefined, {
			partition: 'ada',
			key: 'a session secret of at least sixteen bytes',
			storage: memoryStorage(),
		});
		const list = { ...todos, tags: ['books'] };
		const older = first!.read(list).refresh();
		try {
			await started.promise;
			server.rows[0]!.title = 'Atoll';
			const handle = second!.read(list);
			const refresh = handle.refresh().then(() => handle.getSnapshot());
			second!.invalidate(['books']);
			// A second caller joins the replacement before it reaches the owner.
			const again = handle.refresh();
			await vi.waitFor(() => expect(handle.getSnapshot().value?.[0]?.title).toBe('Atoll'));
			expect((await refresh).value?.[0]?.title).toBe('Atoll');
			await again;
		} finally {
			release.resolve();
			await older;
		}
	});

	it.each([
		['read', todos, 0],
		['view', todoPages, 0],
		['read after many writes', todos, 600],
	] as const)(
		'reloads a %s with a new request even while an older one is in flight, and keeps the newer value',
		async (_, read, writes) => {
			const server = createServer();
			const held: Array<() => void> = [];
			let hold = false;
			const cache: PersistOptions = {
				partition: 'ada',
				key: 'a session secret of at least sixteen bytes',
				storage: memoryStorage(),
			};
			const [first, second] = tabs(
				async (request, signal) => {
					// The server answers now, as of now; the reply reaches the tab when released.
					const reply = await server.transport(request, signal);
					if (hold) await new Promise<void>((resolve) => held.push(resolve));
					return reply;
				},
				2,
				undefined,
				cache,
			);
			const one = await observed(first!.read(read as typeof todos, undefined));
			const two = await observed(second!.read(read as typeof todos, undefined));
			// Writes do not push the read out of what the tab remembers asking for.
			for (let index = 0; index < writes; index++) {
				await second!.write(setDone, { id: `x${index}`, done: true }).catch(() => {});
			}

			hold = true;
			const older = first!.read(read as typeof todos, undefined).refresh();
			await vi.waitFor(() => expect(held).toHaveLength(1));
			server.rows[0]!.title = 'Atoll';
			// The second tab reloads after the change, so the first tab's request cannot answer it.
			const newer = second!.read(read as typeof todos, undefined).refresh();
			await vi.waitFor(() => expect(held).toHaveLength(2));
			held[1]!();
			await newer;
			expect(two()[0]!.title).toBe('Atoll');
			await waitForSaved(cache, read as typeof todos, undefined, two());
			held[0]!();
			await older;
			await new Promise((resolve) => setTimeout(resolve, 50));
			// The older reply, finishing last, does not take the second tab back.
			expect(two()[0]!.title).toBe('Atoll');
			expect(one()[0]!.title).toBe('Tides');
			// Nor does it take the cache back: the next session starts from the newer value.
			await waitForSaved(cache, read as typeof todos, undefined, two());

			// The first tab is not left behind: what it reloads next is the newest, and is saved.
			hold = false;
			server.rows[0]!.title = 'Reef';
			await first!.read(read as typeof todos, undefined).refresh();
			expect(one()[0]!.title).toBe('Reef');
			await waitForSaved(cache, read as typeof todos, undefined, one());
		},
	);

	it('holds an edit to a record another tab is creating until the create is settled', async () => {
		const server = createServer();
		let release!: () => void;
		const [first, second] = tabs(async (request, signal) => {
			if (request.name === addTodo.name) {
				await new Promise<void>((resolve) => (release = resolve));
				return { ok: false, code: 'full' };
			}
			return server.transport(request, signal);
		}, 2);
		await observed(first!.read(todos, undefined));
		const two = await observed(second!.read(todos, undefined));

		const added = first!.write(addTodo, { title: 'Reef' }).catch((error) => error);
		await vi.waitFor(() => expect(two()).toHaveLength(2));
		const edited = second!.write(setDone, { id: two()[1]!.id, done: true }).catch((error) => error);
		await new Promise((resolve) => setTimeout(resolve, 20));
		expect(writeCount(server.log)).toBe(0);
		release();
		expect(((await added) as { code: string }).code).toBe('full');
		await edited;
		// The create was refused, so the edit to its record is never sent.
		expect(writeCount(server.log)).toBe(0);
		await vi.waitFor(() => expect(two()).toHaveLength(1));
	});

	it('shows a write from one tab in the other before its reply, and the same rollback when it is refused', async () => {
		const server = createServer();
		let release!: () => void;
		let refuse = true;
		const [first, second] = tabs(async (request, signal) => {
			if (request.kind === 'write') {
				await new Promise<void>((resolve) => (release = resolve));
				if (refuse) return { ok: false, code: 'missing' };
			}
			return server.transport(request, signal);
		}, 2);
		const one = await observed(first!.read(todos, undefined));
		const two = await observed(second!.read(todos, undefined));

		const refused = first!.write(setDone, { id: 'a', done: true }).catch((error) => error);
		expect(done(one)).toBe(true);
		await vi.waitFor(() => expect(done(two)).toBe(true));
		release();
		expect(((await refused) as { code: string }).code).toBe('missing');
		expect(done(one)).toBe(false);
		await vi.waitFor(() => expect(done(two)).toBe(false));

		refuse = false;
		const saved = first!.write(setDone, { id: 'a', done: true });
		await vi.waitFor(() => expect(done(two)).toBe(true));
		release();
		await saved;
		await vi.waitFor(() => expect(server.rows[0]!.done).toBe(true));
		await new Promise((resolve) => setTimeout(resolve, 20));
		expect(done(two)).toBe(true);
		// The tab that showed it never sent it.
		expect(writeCount(server.log)).toBe(1);
	});

	it('settles an uncertain write in every tab once one tab learns its outcome', async () => {
		const server = createServer();
		const [first, second] = tabs(async (request, signal) => {
			if (request.kind === 'write') throw new Error('connection reset');
			return server.transport(request, signal);
		}, 2);
		const one = await observed(first!.read(todos, undefined));
		const two = await observed(second!.read(todos, undefined));

		const error = (await first!
			.write(setDone, { id: 'a', done: true })
			.catch((reason: unknown) => reason)) as DataUncertainError;
		expect(error).toBeInstanceOf(DataUncertainError);
		await vi.waitFor(() => expect(done(two)).toBe(true));

		// A receipt says it never arrived.
		first!.settle(error.operationId, false);
		expect(done(one)).toBe(false);
		await vi.waitFor(() => expect(done(two)).toBe(false));
	});

	describe('a tab opened from a server render', () => {
		/** The todo list, fresh for a minute, so a seeded or loaded value is shown without loading. */
		const list = read({
			name: todos.name,
			output: todos.output,
			entities: (todos) => Todo.from(todos),
			fresh: 60_000,
		});
		const delivered = read({
			name: 'delivered',
			output: schema<boolean>((value) => typeof value === 'boolean'),
		});
		const options = { ...replicaOptions, contracts: [...contracts, list, delivered] };
		const seededList = (title: string, age: number) => ({
			name: list.name,
			input: undefined,
			age,
			value: [{ id: 'a', title, done: false }],
		});
		/** A page's seed: the server render's todo list, loaded `age` milliseconds before it. */
		const seedOf = (title: string, age: number, cursor?: string) =>
			devalue.stringify({
				reads: [seededList(title, age)],
				cursors: cursor === undefined ? [] : [[todoChanges.name + '\nundefined', cursor]],
			});
		function connect(owner: DataOwner, seed?: string) {
			const channel = new MessageChannel();
			owner.connect(channel.port1);
			const store = createReplica(channel.port2, { ...options, seed });
			closers.push(() => {
				void store.retire();
				channel.port1.close();
				channel.port2.close();
			});
			return store;
		}

		it.each([
			['a newer seed during validation', 5_000, false, 'Lagoon'],
			['an older seed during validation', 20_000, false, 'Reef'],
			['a newer seed after validation', 5_000, true, 'Lagoon'],
		] as const)(
			'shares the latest value when a tab offers %s',
			async (_, age, validated, expected) => {
				const server = createServer();
				const owner = createDataOwner({ transport: server.transport });
				const { output, release } = holdReef();
				const slow = { ...list, output };
				const start = Date.now();
				const clock = vi.spyOn(Date, 'now').mockReturnValue(start);
				try {
					const first = connect(owner, seedOf('Tides', 40_000));
					await first.publish(delivered, undefined, false);
					const one = await observed(first.read(slow));
					server.rows[0]!.title = 'Reef';
					await first.write(setDone, { id: 'a', done: true });
					const waiting = first.prefetch(slow, undefined).then(() => one()[0]!.title);
					// Both seeds follow the initial list. Only the five-second-old seed follows the write.
					clock.mockReturnValue(start + 10_000);
					if (validated) {
						release();
						await waiting;
					}
					const second = connect(
						owner,
						devalue.stringify({
							reads: [
								seededList('Lagoon', age),
								{ name: delivered.name, input: undefined, age: 0, value: true },
							],
							cursors: [],
						}),
					);
					const two = await observed(second.read(list));
					// The second seed reaches the first tab after the list, even if the list must wait.
					second.read(delivered);
					await vi.waitFor(() => expect(first.read(delivered).getSnapshot().value).toBe(true));
					if (expected === 'Lagoon') await vi.waitFor(() => expect(one()[0]!.title).toBe(expected));
					release();
					expect(await waiting).toBe(validated ? 'Reef' : expected);
					await new Promise<void>((resolve) => postHostTask(resolve));
					await vi.waitFor(() =>
						expect([one()[0]!.title, two()[0]!.title]).toEqual([expected, expected]),
					);
				} finally {
					release();
					clock.mockRestore();
				}
			},
		);

		it.each([
			['newer than', 'Lagoon', 0, ['Lagoon', 'Lagoon']],
			['older than', 'Tides', 30_000, ['Atoll', 'Atoll']],
		] as const)(
			'shows in every tab the newer of its seed and what another tab loaded, without loading: a seed %s the load',
			async (_, title, age, shown) => {
				const server = createServer();
				server.rows[0]!.title = 'Atoll';
				const owner = createDataOwner({ transport: server.transport });
				const one = await observed(connect(owner).read(list));
				await new Promise((resolve) => setTimeout(resolve, 5));
				const two = await observed(connect(owner, seedOf(title, age)).read(list));
				await vi.waitFor(() => expect([one()[0]!.title, two()[0]!.title]).toEqual(shown));
				expect(server.log).toEqual(['list']);
			},
		);

		it.each([
			['stands at another position', { cursor: 'after-render' }],
			['has no position yet', {}],
		] as const)(
			'reloads what a feed covers when its seed stood elsewhere than the connection it joins, which %s',
			async (_, frame) => {
				const server = createServer();
				const feedListener: Listener = () => ({
					async *[Symbol.asyncIterator]() {
						yield frame;
						await new Promise(() => {});
					},
				});
				const owner = createDataOwner({ transport: server.transport, listen: feedListener });
				const first = connect(owner);
				await observed(first.read(list));
				closers.push(listen(first, todoChanges).subscribe(() => {}));
				await vi.waitFor(() =>
					expect(listen(first, todoChanges).getSnapshot().status).toBe('live'),
				);

				// The server render read its position before the connection's latest event.
				server.rows[0]!.title = 'Atoll';
				const second = connect(owner, seedOf('Tides', 0, 'before-render'));
				const two = await observed(second.read(list));
				closers.push(listen(second, todoChanges).subscribe(() => {}));
				await vi.waitFor(() => expect(two()[0]!.title).toBe('Atoll'));
			},
		);

		/** A tab whose owner the test plays: it serves the tab, and answers each read with `answer()`. */
		function playedOwner(
			answer: () => unknown,
			list2: Parameters<typeof createReplica>[1]['contracts'],
			seed?: string,
		) {
			const channel = new MessageChannel();
			channel.port1.onmessage = ({ data }) => {
				if (data.t === 'hello') channel.port1.postMessage({ t: 'live' });
				if (data.t === 'request')
					channel.port1.postMessage({
						t: 'reply',
						id: data.id,
						reply: { ok: true, value: answer() },
					});
			};
			const store = createReplica(channel.port2, { ...options, contracts: list2, seed });
			closers.push(() => {
				void store.retire();
				channel.port1.close();
				channel.port2.close();
			});
			return { store, post: (message: object) => channel.port1.postMessage(message) };
		}
		const titled = (title: string) => [{ id: 'a', title, done: false }];

		it("takes a value from an owner of an older build, which doesn't say when it was read", async () => {
			const { store, post } = playedOwner(() => [], [...contracts, list], seedOf('Tides', 0));
			const shown = await observed(store.read(list));
			post({ t: 'value', name: list.name, input: undefined, value: titled('Atoll') });
			await vi.waitFor(() => expect(shown()[0]!.title).toBe('Atoll'));
			expect(store.read(list).getSnapshot().status).toBe('ready');
		});

		it('keeps the newer of two values whose validation overlaps', async () => {
			// An output schema that answers a moment later, as an async validator does.
			const output: StandardSchema<unknown, TodoItem[]> = {
				'~standard': {
					version: 1,
					vendor: 'test',
					validate: (value) =>
						new Promise((resolve) => setTimeout(() => resolve({ value: value as TodoItem[] }), 10)),
				},
			};
			const slow = read({ name: 'todos.slow', output });
			const { store, post } = playedOwner(() => titled('Tides'), [...contracts, slow]);
			const shown = await observed(store.read(slow));
			const loaded = Date.now();
			await new Promise((resolve) => setTimeout(resolve, 30));
			// The newer offer is validated first; the older value lands after it.
			post({
				t: 'offer',
				name: slow.name,
				input: undefined,
				value: titled('Lagoon'),
				at: loaded + 15,
			});
			post({
				t: 'value',
				name: slow.name,
				input: undefined,
				value: titled('Atoll'),
				at: loaded + 5,
			});
			await new Promise((resolve) => setTimeout(resolve, 50));
			expect(shown()[0]!.title).toBe('Lagoon');
		});

		/** The server's transport, holding each list reply, read when it was asked, until released. */
		function held(server: ReturnType<typeof createServer>) {
			const waiting: Array<() => void> = [];
			const transport: Transport = async (request, signal) => {
				const reply = await server.transport(request, signal);
				if (request.name === list.name) await new Promise<void>((go) => waiting.push(go));
				return reply;
			};
			return { transport, release: () => waiting.splice(0).forEach((go) => go()) };
		}

		it('shows a newer seed in a tab that was loading, once its older load lands', async () => {
			const server = createServer();
			server.rows[0]!.title = 'Atoll';
			const { transport, release } = held(server);
			const owner = createDataOwner({ transport });
			const first = connect(owner);
			const reading = first.read(list);
			closers.push(reading.subscribe(() => {}));
			await vi.waitFor(() => expect(server.log).toEqual(['list']));
			// The page was rendered after that load started, with a newer title.
			await new Promise((resolve) => setTimeout(resolve, 5));
			const two = await observed(connect(owner, seedOf('Lagoon', 0)).read(list));
			// The offer reaches the first tab while its load is still held.
			await new Promise((resolve) => setTimeout(resolve, 20));
			release();
			await vi.waitFor(() => expect(reading.getSnapshot().value?.[0]!.title).toBe('Lagoon'));
			expect(two()[0]!.title).toBe('Lagoon');
		});

		it('reloads a seeded read after a feed gap without joining an older request in flight', async () => {
			const server = createServer();
			const feedListener: Listener = () => ({
				async *[Symbol.asyncIterator]() {
					yield { cursor: 'after-render' };
					await new Promise(() => {});
				},
			});
			const { transport, release } = held(server);
			const owner = createDataOwner({ transport, listen: feedListener });
			const first = connect(owner);
			const reading = first.read(list);
			closers.push(reading.subscribe(() => {}));
			await vi.waitFor(() => expect(server.log).toEqual(['list']));
			closers.push(listen(first, todoChanges).subscribe(() => {}));
			await vi.waitFor(() => expect(listen(first, todoChanges).getSnapshot().status).toBe('live'));

			// The first tab's load is still held when the title changes and a page renders.
			server.rows[0]!.title = 'Atoll';
			const second = connect(owner, seedOf('Tides', 0, 'before-render'));
			const handle = second.read(list);
			closers.push(handle.subscribe(() => {}));
			closers.push(listen(second, todoChanges).subscribe(() => {}));
			await vi.waitFor(() => expect(server.log).toEqual(['list', 'list']));
			release();
			await vi.waitFor(() => expect(handle.getSnapshot().value?.[0]!.title).toBe('Atoll'));
		});
	});

	it.each(['port loss', 'disposal'])(
		'releases each tab’s share of a read and feed on %s',
		async (reason) => {
			let readSignal!: AbortSignal;
			let feedSignal!: AbortSignal;
			let preview!: (value: unknown) => void;
			const owner = createDataOwner({
				async *listen(_, signal) {
					feedSignal ??= signal;
					yield {};
					await new Promise((resolve) => signal.addEventListener('abort', resolve));
				},
				transport: (_request, signal, show) => {
					readSignal ??= signal;
					preview ??= show!;
					show!([]);
					return new Promise(() => {});
				},
			});
			const open = () => {
				const { store, port1, port2 } = connectedTab(owner);
				const list = store.read(todos);
				const feed = listen(store, todoChanges);
				closers.push(
					list.subscribe(() => {}),
					feed.subscribe(() => {}),
				);
				return {
					list,
					feed,
					async close() {
						if (reason === 'disposal') return store.dispose();
						const closed = new Promise<void>((resolve) =>
							port1.addEventListener('close', () => resolve()),
						);
						port2.close();
						await closed;
						owner.disconnect(port1);
					},
				};
			};
			const first = open();
			await vi.waitFor(() => {
				expect(first.feed.getSnapshot().status).toBe('live');
				expect(first.list.getSnapshot().preview).toBe(true);
			});
			const second = open();
			await vi.waitFor(() => {
				expect(second.feed.getSnapshot().status).toBe('live');
				expect(second.list.getSnapshot().preview).toBe(true);
			});

			await first.close();
			preview([{ id: 'a', title: 'Reef', done: false }]);
			await vi.waitFor(() => expect(second.list.getSnapshot().value?.[0]?.title).toBe('Reef'));
			expect(readSignal.aborted).toBe(false);
			expect(feedSignal.aborted).toBe(false);
			await second.close();
			await vi.waitFor(() => {
				expect(readSignal.aborted).toBe(true);
				expect(feedSignal.aborted).toBe(true);
			});
		},
	);

	it.each(['preview', 'reply', 'failure'])(
		'keeps delivering a shared read when a port closes during its %s',
		async (lostDuring) => {
			const reply = Promise.withResolvers<DataReply>();
			let preview!: (value: unknown) => void;
			const owner = createDataOwner({
				transport(_request, _signal, show) {
					preview = show!;
					preview([]);
					return reply.promise;
				},
			});
			const { port1, port2 } = new MessageChannel();
			let lost = false;
			const port: OwnerPort = {
				addEventListener: (type, listener) => port1.addEventListener(type, listener),
				start: () => port1.start(),
				postMessage(value) {
					if (lost) {
						owner.disconnect(port);
						throw new Error('port closed');
					}
					port1.postMessage(value);
				},
			};
			owner.connect(port);
			const first = createReplica(port2, replicaOptions);
			closers.push(() => (void first.dispose(), port1.close(), port2.close()));
			const original = first.read(todos);
			closers.push(original.subscribe(() => {}));
			await vi.waitFor(() => expect(original.getSnapshot().preview).toBe(true));
			const peer = connectedTab(owner).store.read(todos);
			closers.push(peer.subscribe(() => {}));
			await vi.waitFor(() => expect(peer.getSnapshot().preview).toBe(true));

			lost = true;
			if (lostDuring === 'failure') {
				reply.reject(new Error('offline'));
				await vi.waitFor(() =>
					expect(peer.getSnapshot()).toMatchObject({ status: 'error', preview: false }),
				);
				return;
			}
			if (lostDuring === 'preview') {
				preview([{ id: 'a', title: 'Reef', done: false }]);
				await vi.waitFor(() => expect(peer.getSnapshot().value?.[0]?.title).toBe('Reef'));
			}
			const value = [{ id: 'a', title: 'Atoll', done: false }];
			reply.resolve({ ok: true, value });
			await vi.waitFor(() => expect(peer.getSnapshot()).toMatchObject({ value, preview: false }));
		},
	);

	it('disposes replicas locally and releases the owner’s last heartbeat without signing out peers', async () => {
		vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
		try {
			const server = createServer();
			const [first, second] = tabs(server.transport, 2);
			// MessageChannel delivery is independent of the fake host timers.
			await new Promise((resolve) => setImmediate(resolve));
			await new Promise((resolve) => setImmediate(resolve));
			await first!.dispose();
			expect(second!.retired).toBe(false);
			await second!.dispose();
			await new Promise((resolve) => setImmediate(resolve));
			expect(vi.getTimerCount()).toBe(0);
		} finally {
			vi.useRealTimers();
		}
	});

	it('settles a write in the other tab after its sender leaves', async () => {
		const server = createServer();
		const reply = Promise.withResolvers<DataReply>();
		const owner = createDataOwner({
			transport(request, signal) {
				if (request.kind !== 'write') return server.transport(request, signal);
				signal.addEventListener('abort', () => reply.reject(signal.reason));
				return reply.promise;
			},
		});
		const sender = connectedTab(owner);
		const peer = connectedTab(owner);
		const list = await observed(peer.store.read(todos));
		void sender.store.write(setDone, { id: 'a', done: true }).catch(() => {});
		await vi.waitFor(() => expect(done(list)).toBe(true));
		owner.disconnect(sender.port1);
		reply.resolve({ ok: false, code: 'missing' });
		await vi.waitFor(() => expect(done(list)).toBe(false));
	});

	it('flushes a replica’s queued save before local disposal without opening a local cache writer', async () => {
		const server = createServer();
		const backing = memoryStorage();
		let commits = 0;
		let keys = 0;
		const storage = {
			...backing,
			async commit(...args: Parameters<typeof backing.commit>) {
				commits++;
				await backing.commit(...args);
			},
		};
		const persist = {
			storage,
			partition: 'ada',
			key: () => (keys++, 'a session secret of at least sixteen bytes'),
			budget: 4096,
		};
		const [first, peer] = tabs(server.transport, 2, undefined, persist);
		await observed(first!.read(todos));
		await vi.waitFor(() => expect(commits).toBeGreaterThan(0));
		const before = commits;
		const beforeKeys = keys;
		await peer!.publish(todos, undefined, [{ id: 'a', title: 'Latest', done: false }]);
		await peer!.dispose();
		await vi.waitFor(() => expect(commits).toBeGreaterThan(before));
		await new Promise<void>((resolve) => postHostTask(resolve));
		expect(keys).toBe(beforeKeys);
		const offline = createDataStore({ transport: unshared, persist });
		expect((await observed(offline.read(todos)))()[0]!.title).toBe('Latest');
	});

	it('forwards a replica’s save whose read is let go before the host task that sends it', async () => {
		const server = createServer();
		const backing = memoryStorage();
		let saved = 0;
		const storage = {
			...backing,
			async commit(...args: Parameters<typeof backing.commit>) {
				saved += args[1].length;
				await backing.commit(...args);
			},
		};
		const persist = {
			storage,
			partition: 'ada',
			key: 'a session secret of at least sixteen bytes',
			budget: 4096,
		};
		const [first] = tabs(server.transport, 2, undefined, persist);
		await first!.prefetch({ ...todos, keep: 10 }, undefined);
		// A busy page runs the expired keep timer before the task that sends the change.
		const busy = performance.now();
		while (performance.now() - busy < 30);
		await vi.waitFor(() => expect(saved).toBe(1), { timeout: 1_000 });
	});

	it('holds one feed connection for every tab, and closes it when the last tab stops listening', async () => {
		const server = createServer();
		const connections: Array<{ signal: AbortSignal; send(frame: FeedFrame): void }> = [];
		const feedListener: Listener = (_request, signal) => ({
			async *[Symbol.asyncIterator]() {
				const queue: FeedFrame[] = [{}];
				let wake = () => {};
				connections.push({ signal, send: (frame) => (queue.push(frame), wake()) });
				signal.addEventListener('abort', () => wake(), { once: true });
				while (!signal.aborted) {
					if (queue.length > 0) yield queue.shift()!;
					else await new Promise<void>((resolve) => (wake = resolve));
				}
			},
		});
		const [first, second] = tabs(server.transport, 2, feedListener);
		const one = await observed(first!.read(todos, undefined));
		const two = await observed(second!.read(todos, undefined));
		const stopFirst = listen(first!, todoChanges).subscribe(() => {});
		const stopSecond = listen(second!, todoChanges).subscribe(() => {});
		await vi.waitFor(() => expect(listen(second!, todoChanges).getSnapshot().status).toBe('live'));
		expect(connections).toHaveLength(1);

		connections[0]!.send({ event: { id: 'a', title: 'Atoll', done: false } });
		await vi.waitFor(() => expect(one()[0]!.title).toBe('Atoll'));
		await vi.waitFor(() => expect(two()[0]!.title).toBe('Atoll'));

		stopFirst();
		await new Promise((resolve) => setTimeout(resolve, 20));
		expect(connections[0]!.signal.aborted).toBe(false);
		stopSecond();
		await vi.waitFor(() => expect(connections[0]!.signal.aborted).toBe(true));
	});
});

/**
 * Fencing owners behind a stand-in SharedWorker: one owner per worker name, as
 * the browser keeps one worker per name, each recording the origin's account in
 * IndexedDB. Returns a function that opens a tab's replica for an account.
 */
function sharedWorkers(transport: Transport, local: Transport = unshared) {
	const owners = new Map<string, DataOwner>();
	vi.stubGlobal(
		'SharedWorker',
		class extends EventTarget {
			port: MessagePort;
			constructor(_url: string, { name }: { name: string }) {
				super();
				let owner = owners.get(name);
				if (!owner) owners.set(name, (owner = createDataOwner({ transport, fence: true })));
				const channel = new MessageChannel();
				owner.connect(channel.port1);
				this.port = channel.port2;
				closers.push(() => (channel.port1.close(), channel.port2.close()));
			}
		},
	);
	return (account: string) =>
		createReplica(sharedOwner(account)!, { ...replicaOptions, transport: local });
}

async function accountStore<T>(
	mode: IDBTransactionMode,
	use: (store: IDBObjectStore) => IDBRequest<T>,
	name = 'octane-data-account',
) {
	const opening = indexedDB.open(name, 1);
	opening.onupgradeneeded = () => opening.result.createObjectStore('account');
	const database = await new Promise<IDBDatabase>(
		(resolve) => (opening.onsuccess = () => resolve(opening.result)),
	);
	const request = use(database.transaction('account', mode).objectStore('account'));
	const value = await new Promise<T>(
		(resolve) => (request.onsuccess = () => resolve(request.result)),
	);
	database.close();
	return value;
}
const recordedAccount = () => accountStore('readonly', (store) => store.get(0));
const recordedExplicitAccount = () =>
	accountStore('readonly', (store) => store.get(0), 'octane-data-account-explicit');
const recordAccount = (value: object) => accountStore('readwrite', (store) => store.put(value, 0));

describe('octane/data replies validated by the owner', () => {
	/** A meeting's start, sent as text and validated into whatever `into` makes of it. */
	class Start {
		constructor(readonly at: string) {}
	}
	function startSchema(
		into: (at: string) => unknown,
		calls: string[],
		label: string,
		persist = false,
	) {
		const output: StandardSchema<unknown, { start: unknown }> = {
			'~standard': {
				version: 1,
				vendor: 'test',
				validate(value) {
					calls.push(label);
					const at = (value as { start?: unknown }).start;
					return typeof at === 'string'
						? { value: { start: into(at) } }
						: { issues: [{ message: 'Expected a start', path: ['start'] }] };
				},
			},
		};
		return read({ name: 'meeting', output, version: '1', persist });
	}

	/**
	 * An owner serving `count` tabs of one build. The owner and the tabs each
	 * hold their own copy of the build's contracts, as a worker and its pages do.
	 */
	function served(
		reply: unknown,
		into: (at: string) => unknown,
		options: { count?: number; ownerVersion?: string } = {},
	) {
		const calls: string[] = [];
		const onPage = startSchema(into, calls, 'page');
		const inWorker = startSchema(into, calls, 'worker');
		const ownerRead =
			options.ownerVersion === undefined
				? inWorker
				: { ...inWorker, version: options.ownerVersion };
		const owner = createDataOwner({
			transport: async () => ({
				ok: true,
				value: typeof reply === 'function' ? reply() : reply,
			}),
			contracts: [...contracts, ownerRead],
		});
		const stores = Array.from({ length: options.count ?? 1 }, () => {
			const channel = new MessageChannel();
			owner.connect(channel.port1);
			const store = createReplica(channel.port2, {
				...replicaOptions,
				contracts: [...contracts, onPage],
			});
			closers.push(() => (void store.dispose(), channel.port1.close(), channel.port2.close()));
			return store;
		});
		return { stores, read: onPage, calls };
	}

	it('adopts a reply the owner validated with the same build’s schema, without validating it on the page', async () => {
		const {
			stores,
			read: meeting,
			calls,
		} = served({ start: '2026-11-24T10:00:00Z' }, (at) => new Date(at));
		const shown = await observed(stores[0]!.read(meeting));
		// The schema's output, a Date, crosses to the page intact.
		expect(shown().start).toEqual(new Date('2026-11-24T10:00:00Z'));
		expect(calls).toEqual(['worker']);
	});

	it('gives the value it validated to every other tab holding the read, which adopts it as it came', async () => {
		let hour = 10;
		const {
			stores,
			read: meeting,
			calls,
		} = served(
			() => ({ start: `2026-11-24T${hour++}:00:00Z` }),
			(at) => new Date(at),
			{ count: 2 },
		);
		const [first, second] = stores as [DataStore, DataStore];
		const there = await observed(second.read(meeting));
		const here = first.read(meeting);
		await observed(here);
		// A reload in one tab reaches the other, validated once, in the worker.
		await here.refresh();
		await vi.waitFor(() => expect(there().start).toEqual(new Date('2026-11-24T12:00:00Z')));
		expect(calls).toEqual(['worker', 'worker', 'worker']);
	});

	it('gives the value to another tab holding a read whose input JSON would change, such as a Date', async () => {
		let hour = 10;
		const { stores, read: meeting } = served(
			() => ({ start: `2026-11-24T${hour++}:00:00Z` }),
			(at) => at,
			{ count: 2 },
		);
		const [first, second] = stores as [DataStore, DataStore];
		const day = { on: new Date('2026-11-24T00:00:00Z') };
		const there = await observed(second.read(meeting, day));
		const here = first.read(meeting, day);
		await observed(here);
		await here.refresh();
		// The other tab finds the read by its input, so the message carries the Date as it came.
		await vi.waitFor(() => expect(there().start).toBe('2026-11-24T12:00:00Z'));
	});

	it('leaves a value the trip would change to the page’s own validator, such as a class instance', async () => {
		const {
			stores,
			read: meeting,
			calls,
		} = served({ start: '2026-11-24T10:00:00Z' }, (at) => new Start(at));
		const shown = await observed(stores[0]!.read(meeting));
		expect(shown().start).toBeInstanceOf(Start);
		expect(calls).toEqual(['worker', 'page']);
	});

	/** A list the schema makes with `extra` set as a property beside its items, as a clone would copy it. */
	const listWith = (items: unknown[], extra: unknown) => Object.assign(items, { extra });
	it.each([
		['a class instance among its items', (at: string) => [at, new Start(at)]],
		[
			'a class instance as a property beside its items',
			(at: string) => listWith([at], new Start(at)),
		],
		[
			'a function beside the items of a list with a hole',
			(at: string) => listWith([at, , at], () => at),
		],
		['a class instance 1,000 lists deep', (at: string) => nested(1000, new Start(at))],
	])('leaves a list holding %s to the page’s own validator', async (_, into) => {
		const { stores, read: meeting, calls } = served({ start: '2026-11-24T10:00:00Z' }, into);
		await observed(stores[0]!.read(meeting));
		expect(calls).toEqual(['worker', 'page']);
	});

	it('adopts a list of plain data the owner validated, holes and other properties included', async () => {
		const {
			stores,
			read: meeting,
			calls,
		} = served({ start: '2026-11-24T10:00:00Z' }, (at) => listWith([at, , { at }], [at]));
		const shown = await observed(stores[0]!.read(meeting));
		const list = shown().start as unknown as unknown[] & { extra: unknown };
		expect(list).toHaveLength(3);
		expect(1 in list).toBe(false);
		expect(list[2]).toEqual({ at: '2026-11-24T10:00:00Z' });
		expect(list.extra).toEqual(['2026-11-24T10:00:00Z']);
		expect(calls).toEqual(['worker']);
	});

	/** `inner`, in `depth` lists, each inside the next. */
	const nested = (depth: number, inner: unknown) => {
		let value = inner;
		for (let level = 0; level < depth; level++) value = [value];
		return value;
	};
	it.each([
		[
			'a list that holds itself',
			(at: string) => {
				const list: unknown[] = [at];
				list.push(list);
				return list;
			},
		],
		[
			// 2^40 paths to one object: a walk that followed each would never end.
			'one object reached by many paths',
			(at: string) => {
				let value: unknown = { at };
				for (let level = 0; level < 40; level++) value = [value, value];
				return value;
			},
		],
		['plain data 1,000 lists deep', (at: string) => nested(1000, { at })],
	])('adopts %s, which the owner validated', async (_, into) => {
		const { stores, read: meeting, calls } = served({ start: '2026-11-24T10:00:00Z' }, into);
		const shown = await observed(stores[0]!.read(meeting));
		expect(shown().start).toBeInstanceOf(Array);
		expect(calls).toEqual(['worker']);
	});

	it('keeps a property beside the items of a list with no hole', async () => {
		const {
			stores,
			calls,
			read: meeting,
		} = served({ start: '2026-11-24T10:00:00Z' }, (at) => listWith([at], [at]));
		const shown = await observed(stores[0]!.read(meeting));
		const list = shown().start as unknown as unknown[] & { extra: unknown };
		expect([...list]).toEqual(['2026-11-24T10:00:00Z']);
		expect(list.extra).toEqual(['2026-11-24T10:00:00Z']);
		expect(calls).toEqual(['worker']);
	});

	it('keeps an object the value reaches twice as one object in the tab', async () => {
		const {
			stores,
			calls,
			read: meeting,
		} = served({ start: '2026-11-24T10:00:00Z' }, (at) => {
			const shared = { at };
			return [shared, shared];
		});
		const shown = await observed(stores[0]!.read(meeting));
		const [first, second] = shown().start as unknown as [object, object];
		expect(first).toEqual({ at: '2026-11-24T10:00:00Z' });
		expect(first).toBe(second);
		expect(calls).toEqual(['worker']);
	});

	it('leaves an invalid reply to the page, which reports what was wrong', async () => {
		const { stores, read: meeting } = served({ begins: 'soon' }, (at) => at);
		const handle = stores[0]!.read(meeting);
		closers.push(handle.subscribe(() => {}));
		await vi.waitFor(() => expect(handle.getSnapshot().status).toBe('error'));
		expect(handle.getSnapshot().error).toMatchObject({
			code: 'invalid',
			issues: [{ message: 'Expected a start' }],
		});
	});

	it('restores a cached value the worker validated, without validating it on the page', async () => {
		const storage = memoryStorage();
		let saved = 0;
		const cache: PersistOptions = {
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
		const calls: string[] = [];
		// The cache keeps what the schema made of a value and validates that on restore, so the
		// schema must accept its own output.
		const asText = (at: string) => at;
		/** A worker over the account's cache, and one tab whose requests go through `transport`. */
		const session = (transport: Transport) => {
			const owner = createDataOwner({
				transport,
				persist: () => cache,
				contracts: [...contracts, startSchema(asText, calls, 'worker', true)],
			});
			const channel = new MessageChannel();
			owner.connect(channel.port1);
			const meeting = startSchema(asText, calls, 'page', true);
			const store = createReplica(channel.port2, {
				...replicaOptions,
				persist: cache,
				contracts: [...contracts, meeting],
			});
			closers.push(() => (void store.dispose(), channel.port1.close(), channel.port2.close()));
			return { store, meeting };
		};
		const first = session(async () => ({ ok: true, value: { start: '2026-11-24T10:00:00Z' } }));
		await observed(first.store.read(first.meeting));
		await vi.waitFor(() => expect(saved).toBe(1));
		await first.store.dispose();

		// The next session starts offline, so what it shows comes from the cache.
		calls.length = 0;
		const next = session(() => new Promise(() => {}));
		const handle = next.store.read(next.meeting);
		closers.push(handle.subscribe(() => {}));
		await vi.waitFor(() =>
			expect(handle.getSnapshot().value).toEqual({ start: '2026-11-24T10:00:00Z' }),
		);
		expect(calls).toEqual(['worker']);
	});

	it('takes the value a seeded tab offers, as that tab’s schema made it, without validating it again', async () => {
		const owner = createDataOwner({
			transport: async () => ({ ok: true, value: { start: '2026-11-24T10:00:00Z' } }),
		});
		const calls: string[] = [];
		const tab = (seed?: string) => {
			const meeting = startSchema((at) => new Date(at), calls, 'page');
			const channel = new MessageChannel();
			owner.connect(channel.port1);
			const store = createReplica(channel.port2, {
				...replicaOptions,
				contracts: [...contracts, meeting],
				seed,
			});
			closers.push(() => (void store.dispose(), channel.port1.close(), channel.port2.close()));
			return { store, meeting };
		};
		const loaded = tab();
		const shown = await observed(loaded.store.read(loaded.meeting));
		await new Promise((resolve) => setTimeout(resolve, 5));
		// A tab the server rendered later, with a newer start, offers its value to the others.
		const seed = devalue.stringify({
			reads: [
				{ name: 'meeting', input: undefined, age: 0, value: { start: '2026-11-24T11:00:00Z' } },
			],
		});
		const seeded = tab(seed);
		calls.length = 0;
		expect((await observed(seeded.store.read(seeded.meeting)))().start).toEqual(
			new Date('2026-11-24T11:00:00Z'),
		);
		// Its value, a Date, is what its schema made of the text: validating it again would refuse it.
		await vi.waitFor(() => expect(shown().start).toEqual(new Date('2026-11-24T11:00:00Z')));
		expect(calls).toEqual(['page']);
	});

	it('validates nothing for tabs whose build has other contracts than its own', async () => {
		const {
			stores,
			read: meeting,
			calls,
		} = served({ start: '2026-11-24T10:00:00Z' }, (at) => new Date(at), {
			ownerVersion: '2',
		});
		const shown = await observed(stores[0]!.read(meeting));
		expect(shown().start).toEqual(new Date('2026-11-24T10:00:00Z'));
		expect(calls).toEqual(['page']);
	});
});

describe('octane/data previews, writes and feed events validated by the owner', () => {
	/**
	 * One build's contracts, each schema logging `side` when it runs: a meeting
	 * read whose start becomes a Date, a write that moves it and returns it, and
	 * a feed announcing moves. The owner and the tabs each build their own copy,
	 * as a worker and its pages do.
	 */
	function build(side: string, calls: string[], delays: number[] = []) {
		const schema = (what: string) => {
			const output: StandardSchema<unknown, { start: Date }> = {
				'~standard': {
					version: 1,
					vendor: 'test',
					validate(value) {
						calls.push(`${side} ${what}`);
						const at = (value as { start?: unknown }).start;
						const result =
							typeof at === 'string' || at instanceof Date
								? { value: { start: new Date(at) } }
								: { issues: [{ message: 'Expected a start' }] };
						const delay = side === 'worker' ? delays.shift() : undefined;
						return delay === undefined
							? result
							: new Promise((resolve) => setTimeout(() => resolve(result), delay));
					},
				},
			};
			return output;
		};
		const meeting = read({ name: 'meeting', output: schema('read') });
		const move = write({
			name: 'meeting.move',
			input: schema('input'),
			output: schema('write'),
		});
		const moved = feed({
			name: 'meeting.moved',
			event: schema('event'),
			changes: (event) => ({ read: meeting, value: event }),
			covers: ['meeting'],
		});
		return { meeting, move, moved, contracts: [...contracts, meeting, move, moved] };
	}

	function served(options: {
		transport: Transport;
		listen?: Listener;
		count?: number;
		delays?: number[];
	}) {
		const calls: string[] = [];
		const owner = createDataOwner({
			transport: options.transport,
			listen: options.listen,
			contracts: build('worker', calls, options.delays).contracts,
		});
		const page = build('page', calls);
		const stores = Array.from({ length: options.count ?? 1 }, () => {
			const channel = new MessageChannel();
			owner.connect(channel.port1);
			const store = createReplica(channel.port2, { ...replicaOptions, contracts: page.contracts });
			closers.push(() => (void store.dispose(), channel.port1.close(), channel.port2.close()));
			return store;
		});
		return { stores, page, calls };
	}
	const at = (hour: number) => ({ start: `2026-11-24T${hour}:00:00Z` });
	const date = (hour: number) => new Date(`2026-11-24T${hour}:00:00Z`);
	const onPage = (calls: string[], what: string) => calls.filter((call) => call === `page ${what}`);

	it('shows the previews the worker validated, in the order they came, without validating them on the page', async () => {
		let reply!: () => void;
		const { stores, page, calls } = served({
			// The first preview validates more slowly than the second.
			delays: [30, 0],
			transport: (_request, _signal, preview) => {
				preview?.(at(9));
				preview?.(at(10));
				return new Promise((resolve) => (reply = () => resolve({ ok: true, value: at(11) })));
			},
		});
		const handle = stores[0]!.read(page.meeting);
		closers.push(handle.subscribe(() => {}));
		await vi.waitFor(() => expect(handle.getSnapshot().value?.start).toEqual(date(10)));
		await new Promise((resolve) => setTimeout(resolve, 50));
		// The slower first preview did not come after the second.
		expect(handle.getSnapshot()).toMatchObject({ preview: true, value: { start: date(10) } });
		reply();
		await vi.waitFor(() => expect(handle.getSnapshot().value?.start).toEqual(date(11)));
		expect(onPage(calls, 'read')).toEqual([]);
	});

	it('confirms a write with the output and the reads it returns as the worker validated them, in every tab', async () => {
		const { stores, page, calls } = served({
			count: 2,
			transport: async (request) =>
				request.kind === 'write'
					? {
							ok: true,
							value: at(14),
							refreshed: [{ name: 'meeting', input: undefined, value: at(14) }],
						}
					: { ok: true, value: at(9) },
		});
		const [mine, theirs] = stores as [DataStore, DataStore];
		const here = await observed(mine.read(page.meeting));
		const there = await observed(theirs.read(page.meeting));
		const output = await mine.write(page.move, { start: date(14) });
		expect(output).toEqual({ start: date(14) });
		await vi.waitFor(() => expect(there().start).toEqual(date(14)));
		expect(here().start).toEqual(date(14));
		// Each tab validated the write's input for its own edit, and nothing the server sent.
		expect(onPage(calls, 'write')).toEqual([]);
		expect(onPage(calls, 'read')).toEqual([]);
	});

	it('applies feed events the worker validated, without validating them on the page', async () => {
		const { stores, page, calls } = served({
			transport: async () => ({ ok: true, value: at(9) }),
			listen: async function* () {
				yield { cursor: '1', event: at(15) } as FeedFrame;
				await new Promise(() => {});
			},
		});
		const shown = await observed(stores[0]!.read(page.meeting));
		closers.push(listen(stores[0]!, page.moved).subscribe(() => {}));
		await vi.waitFor(() => expect(shown().start).toEqual(date(15)));
		expect(onPage(calls, 'event')).toEqual([]);
	});

	it('shows a preview whose validated value is not an object, validated again on the page from what the server sent', async () => {
		const calls: string[] = [];
		// Text in, a number out: validating the number again fails.
		const count = (side: string) =>
			read({
				name: 'count',
				output: {
					'~standard': {
						version: 1,
						vendor: 'test',
						validate(value) {
							calls.push(side);
							return typeof value === 'string'
								? { value: Number(value) }
								: { issues: [{ message: 'Expected text' }] };
						},
					},
				} as StandardSchema<unknown, number>,
			});
		const owner = createDataOwner({
			transport: (_request, _signal, preview) => {
				preview?.('41');
				return new Promise(() => {});
			},
			contracts: [...contracts, count('worker')],
		});
		const channel = new MessageChannel();
		owner.connect(channel.port1);
		const page = count('page');
		const store = createReplica(channel.port2, {
			...replicaOptions,
			contracts: [...contracts, page],
		});
		closers.push(() => (void store.dispose(), channel.port1.close(), channel.port2.close()));
		const handle = store.read(page);
		closers.push(handle.subscribe(() => {}));
		await vi.waitFor(() =>
			expect(handle.getSnapshot()).toMatchObject({ preview: true, value: 41 }),
		);
		expect(calls).toEqual(['worker', 'page']);
	});

	it('leaves a write reply to the page when a read it returns does not validate in the worker', async () => {
		const { stores, page, calls } = served({
			transport: async (request) =>
				request.kind === 'write'
					? {
							ok: true,
							value: at(14),
							refreshed: [{ name: 'meeting', input: undefined, value: { begins: 'soon' } }],
						}
					: { ok: true, value: at(9) },
		});
		await observed(stores[0]!.read(page.meeting));
		await stores[0]!.write(page.move, { start: date(14) });
		// The page validates the whole reply itself, output included.
		expect(onPage(calls, 'write')).toEqual(['page write']);
	});
});

describe('octane/data contract identity', () => {
	const shaped = (shape: object): StandardSchema<unknown, { start: string }> => ({
		'~standard': {
			version: 1,
			vendor: 'test',
			validate: (value: unknown) => ({ value: value as { start: string } }),
			jsonSchema: { input: () => shape, output: () => shape },
		} as never,
	});
	const build = (writeShape: object, eventShape: object) => [
		write({ name: 'meeting.move', input: shaped({}), output: shaped(writeShape) }),
		feed({ name: 'meeting.moved', event: shaped(eventShape), changes: () => [], covers: [] }),
	];
	const text = { type: 'object', properties: { start: { type: 'string' } } };
	const number = { type: 'object', properties: { start: { type: 'number' } } };

	it('tells builds apart by the shape of each write’s output and each feed’s event', () => {
		expect(contractIdentity(build(text, text))).toBe(contractIdentity(build(text, text)));
		expect(contractIdentity(build(number, text))).not.toBe(contractIdentity(build(text, text)));
		expect(contractIdentity(build(text, number))).not.toBe(contractIdentity(build(text, text)));
	});

	it('tells a write with an output schema from one without, whatever the schema describes', () => {
		// A schema that describes no shape, as many with transforms do.
		const opaque: StandardSchema<unknown, unknown> = {
			'~standard': { version: 1, vendor: 'test', validate: (value: unknown) => ({ value }) },
		};
		const move = (output?: StandardSchema<unknown, unknown>) => [
			write({ name: 'meeting.move', input: opaque, ...(output && { output }) }),
		];
		expect(contractIdentity(move(opaque))).not.toBe(contractIdentity(move()));
		expect(contractIdentity(move(opaque))).toBe(contractIdentity(move(opaque)));
	});

	it('tells builds apart by each write’s and each feed’s version, where their schemas describe nothing', () => {
		const opaque: StandardSchema<unknown, unknown> = {
			'~standard': { version: 1, vendor: 'test', validate: (value: unknown) => ({ value }) },
		};
		const versioned = (writeVersion: string, feedVersion: string) => [
			write({ name: 'meeting.move', input: opaque, output: opaque, version: writeVersion }),
			feed({
				name: 'meeting.moved',
				event: opaque,
				changes: () => [],
				covers: [],
				version: feedVersion,
			}),
		];
		expect(contractIdentity(versioned('', ''))).toBe(contractIdentity(versioned('', '')));
		expect(contractIdentity(versioned('2', ''))).not.toBe(contractIdentity(versioned('', '')));
		expect(contractIdentity(versioned('', '2'))).not.toBe(contractIdentity(versioned('', '')));
	});

	it('keeps a tab whose build declares another version of a write on its own store', async () => {
		const server = createServer();
		const owner = createDataOwner({ transport: server.transport });
		const own: string[] = [];
		const tab = (list: typeof contracts) => {
			const channel = new MessageChannel();
			owner.connect(channel.port1);
			closers.push(() => (channel.port1.close(), channel.port2.close()));
			const store = createReplica(channel.port2, {
				transport: (request, signal) => (own.push(request.name), server.transport(request, signal)),
				contracts: list,
			});
			closers.push(() => void store.dispose());
			return store;
		};
		const nextDeploy = contracts.map((contract) =>
			contract === setDone ? { ...setDone, version: '2' } : contract,
		);
		await observed(tab(contracts).read(todos));
		await observed(tab(nextDeploy).read(todos));
		// The first build set the owner's contracts; the other deploy loaded on its own.
		expect(own).toEqual(['todos.list']);
		expect(server.log).toEqual(['list', 'list']);
	});
});

describe('octane/data owners across builds and crashes', () => {
	afterEach(() => {
		vi.useRealTimers();
		vi.unstubAllGlobals();
	});

	it('shares the owner only between builds with the same contracts; any other tab keeps its own store', async () => {
		const server = createServer();
		const owner = createDataOwner({
			transport: async (request, signal) => {
				await new Promise((resolve) => setTimeout(resolve, 30));
				return server.transport(request, signal);
			},
		});
		const own: string[] = [];
		const tab = (port: MessagePort | null, list: typeof contracts) =>
			createReplica(port, {
				transport: (request, signal) => (own.push(request.name), server.transport(request, signal)),
				contracts: list,
			});
		const connected = () => {
			const channel = new MessageChannel();
			owner.connect(channel.port1);
			closers.push(() => (channel.port1.close(), channel.port2.close()));
			return channel.port2;
		};
		// Another deploy, which no longer has `removeTodo`, and a browser without SharedWorker.
		const stores = [
			tab(connected(), contracts),
			tab(connected(), contracts),
			tab(
				connected(),
				contracts.filter((contract) => contract !== removeTodo),
			),
			tab(null, contracts),
		];
		for (const store of stores) closers.push(() => void store.retire());
		await Promise.all(stores.map((store) => observed(store.read(todos, undefined))));
		// The compatible pair shared one request; the others each loaded on their own.
		expect(own).toEqual(['todos.list', 'todos.list']);
		expect(server.log).toEqual(['list', 'list', 'list']);
	});

	it('reconnects to a new owner when the worker stops answering, without sending a write twice', async () => {
		vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'Date'] });
		const server = createServer();
		const workers: Array<{ channel: MessageChannel; hang: boolean }> = [];
		vi.stubGlobal(
			'SharedWorker',
			class extends EventTarget {
				port: MessagePort;
				constructor() {
					super();
					// Each construction after a crash starts a new worker, with a new owner.
					const worker = { channel: new MessageChannel(), hang: false };
					workers.push(worker);
					createDataOwner({
						transport: async (request, signal) => {
							if (worker.hang) return new Promise<DataReply>(() => {});
							return server.transport(request, signal);
						},
					}).connect(worker.channel.port1);
					this.port = worker.channel.port2;
					closers.push(() => (worker.channel.port1.close(), worker.channel.port2.close()));
				}
			},
		);
		const store = createReplica(sharedOwner('ada'), replicaOptions);
		closers.push(() => void store.retire());
		const list = store.read(todos, undefined);
		await observed(list);

		// The worker stops answering, with a reload and a write in flight.
		workers[0]!.hang = true;
		const reload = list.refresh();
		const write = store.write(setDone, { id: 'a', done: true }).catch((error: unknown) => error);
		await vi.waitFor(() => expect(done(() => list.getSnapshot().value!)).toBe(true));
		workers[0]!.channel.port1.close();
		await vi.advanceTimersByTimeAsync(20_000);

		await vi.waitFor(() => expect(workers).toHaveLength(2));
		await reload;
		expect(list.getSnapshot().status).toBe('ready');
		// The write may have reached the server before the crash, so it is uncertain, never resent.
		expect(await write).toBeInstanceOf(DataUncertainError);
		expect(writeCount(server.log)).toBe(0);
	});

	it('finishes the same pending read when a suspended tab resumes before the reply', async () => {
		vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'Date'] });
		const server = createServer();
		let hold = false;
		const started = Promise.withResolvers<AbortSignal>();
		const reply = Promise.withResolvers<DataReply>();
		const [store] = tabs((request, signal) => {
			if (!hold) return server.transport(request, signal);
			hold = false;
			started.resolve(signal);
			return reply.promise;
		}, 1);
		const list = store!.read(todos);
		await observed(list);
		hold = true;
		const loading = list.refresh();
		const signal = await started.promise;
		document.dispatchEvent(new Event('freeze'));
		await vi.advanceTimersByTimeAsync(60_000);
		expect(signal.aborted).toBe(false);
		document.dispatchEvent(new Event('resume'));
		await vi.waitFor(() => expect(list.getSnapshot().refreshing).toBe(true));
		reply.resolve({ ok: true, value: [{ id: 'a', title: 'Atoll', done: false }] });
		await loading;
		await vi.waitFor(() => expect(list.getSnapshot().value?.[0]?.title).toBe('Atoll'));
	});

	it('serves a tab again when it wakes after being dropped as silent, while its account is unchanged', async () => {
		vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'Date'] });
		const server = createServer();
		const signals: AbortSignal[] = [];
		const feedListener: Listener = (_request, signal) => ({
			async *[Symbol.asyncIterator]() {
				signals.push(signal);
				yield {};
				await new Promise((resolve) => signal.addEventListener('abort', resolve));
			},
		});
		const owner = createDataOwner({ transport: server.transport, listen: feedListener });
		const channel = new MessageChannel();
		owner.connect(channel.port1);
		closers.push(() => (channel.port1.close(), channel.port2.close()));
		// A frozen tab runs nothing, its heartbeat included, until it resumes.
		const store = createReplica(channel.port2, replicaOptions);
		const list = store.read(todos, undefined);
		await observed(list);
		closers.push(listen(store, todoChanges).subscribe(() => {}));
		await vi.waitFor(() => expect(signals).toHaveLength(1));

		document.dispatchEvent(new Event('freeze'));
		await vi.advanceTimersByTimeAsync(20_000);
		await vi.waitFor(() => expect(signals[0]!.aborted).toBe(true));
		document.dispatchEvent(new Event('resume'));
		await vi.waitFor(() => expect(list.getSnapshot().status).toBe('ready'));
		expect(store.retired).toBe(false);
		// Its feed connects again through the owner.
		await vi.advanceTimersByTimeAsync(5_000);
		await vi.waitFor(() => expect(signals).toHaveLength(2));

		// Silent again, it is dropped again.
		document.dispatchEvent(new Event('freeze'));
		await vi.advanceTimersByTimeAsync(20_000);
		await vi.waitFor(() => expect(signals[1]!.aborted).toBe(true));
		document.dispatchEvent(new Event('resume'));
	});

	it('keeps its owner while the browser throttles its timers, as long as each ping is answered', async () => {
		vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'Date'] });
		const server = createServer();
		const owner = createDataOwner({ transport: server.transport });
		const channel = new MessageChannel();
		owner.connect(channel.port1);
		closers.push(() => (channel.port1.close(), channel.port2.close()));
		const store = createReplica(channel.port2, replicaOptions);
		const list = store.read(todos, undefined);
		await observed(list);
		// A background tab's timers fire a minute apart; each ping is still answered.
		for (let tick = 0; tick < 4; tick++) {
			vi.setSystemTime(Date.now() + 60_000);
			await vi.advanceTimersByTimeAsync(5_000);
			await new Promise((resolve) => setImmediate(resolve));
		}
		// Still served by the owner: this tab's own transport would refuse.
		await list.refresh();
		expect(list.getSnapshot().status).toBe('ready');
		expect(server.log).toEqual(['list', 'list']);
	});

	it('drops a tab that stops answering from the feeds it listened to', async () => {
		vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'Date'] });
		const server = createServer();
		const signals: AbortSignal[] = [];
		const feedListener: Listener = (_request, signal) => ({
			async *[Symbol.asyncIterator]() {
				signals.push(signal);
				yield {};
				await new Promise((resolve) => signal.addEventListener('abort', resolve));
			},
		});
		const owner = createDataOwner({ transport: server.transport, listen: feedListener });
		const channel = new MessageChannel();
		owner.connect(channel.port1);
		const store = createReplica(channel.port2, replicaOptions);
		closers.push(() => (channel.port1.close(), channel.port2.close()));
		const stop = listen(store, todoChanges).subscribe(() => {});
		closers.push(stop);
		await vi.waitFor(() => expect(listen(store, todoChanges).getSnapshot().status).toBe('live'));

		// The tab's process ends without a word: its port goes quiet.
		channel.port2.close();
		await vi.advanceTimersByTimeAsync(20_000);
		await vi.waitFor(() => expect(signals[0]!.aborted).toBe(true));
	});
});

describe('octane/data in a SharedWorker', () => {
	beforeEach(() => {
		globalThis.indexedDB = new IDBFactory();
	});
	afterEach(() => {
		vi.unstubAllGlobals();
	});

	/** The host can discover a closed port while trying to deliver a message. */
	function bufferedTab(owner: DataOwner, account = 'ada') {
		let onDelivery: (() => void) | undefined;
		let receive!: (event: { data: unknown }) => void;
		let deliver!: typeof receive;
		let fail = false;
		let lost = false;
		let held: unknown[] | undefined = [];
		const host: OwnerPort = {
			addEventListener: (_, listener) => {
				receive = listener;
			},
			postMessage(data) {
				if (lost) {
					owner.disconnect(host);
					throw new Error('port closed');
				}
				if (fail) {
					fail = false;
					throw new Error('delivery failed');
				}
				const after = onDelivery;
				onDelivery = undefined;
				deliver({ data });
				after?.();
			},
		};
		owner.connect(host);
		vi.stubGlobal(
			'SharedWorker',
			class extends EventTarget {
				port: OwnerPort = {
					addEventListener: (_, listener) => {
						deliver = listener;
					},
					postMessage(data) {
						if (held) held.push(data);
						else receive({ data });
					},
				};
			},
		);
		const store = createReplica(sharedOwner(account), replicaOptions);
		closers.push(
			() => owner.disconnect(host),
			() => void store.dispose(),
		);
		function release() {
			const messages = held;
			held = undefined;
			for (const data of messages ?? []) receive({ data });
		}
		return {
			store,
			release,
			failNextDelivery() {
				fail = true;
			},
			afterNextDelivery(callback: () => void) {
				onDelivery = callback;
			},
			disconnect: () => owner.disconnect(host),
			hold() {
				held = [];
			},
			lose() {
				lost = true;
				release();
			},
		};
	}

	function closingTab(owner: DataOwner, account = 'ada') {
		const tab = bufferedTab(owner, account);
		tab.release();
		return tab;
	}

	it('skips a read that loses its last tab before transport starts', async () => {
		const server = createServer();
		const owner = createDataOwner({ transport: server.transport });
		const tab = bufferedTab(owner);
		closers.push(tab.store.read(todos).subscribe(() => {}));
		await new Promise((resolve) => setImmediate(resolve));
		tab.release();
		tab.disconnect();
		await new Promise((resolve) => setImmediate(resolve));
		expect(server.log).toEqual([]);
	});

	it('sends sign-out before a subscriber closes the retiring tab', async () => {
		const open = sharedWorkers(createServer().transport);
		const port = sharedOwner('ada')!;
		const first = createReplica(port, replicaOptions);
		const other = open('ada');
		const list = first.read(todos);
		const shared = other.read(todos);
		await observed(list);
		await observed(shared);
		closers.push(
			list.subscribe(() => {
				if (first.retired) port.close?.();
			}),
		);
		// Closing the tab also loses its confirmation. Keep its retries on this clock.
		vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'], shouldClearNativeTimers: true });
		try {
			await first.retire();
		} finally {
			vi.useRealTimers();
		}
		await vi.waitFor(() => expect(other.retired).toBe(true));
		expect(shared.getSnapshot().value).toBeUndefined();
	});

	it('clears the tab and retries failed sign-out sends until the owner responds', async () => {
		const owner = createDataOwner({ transport: createServer().transport });
		const { store, port2 } = connectedTab(owner);
		const peer = connectedTab(owner).store;
		const list = store.read(todos);
		await observed(list);
		await observed(peer.read(todos));
		const fail = () => {
			throw new Error('delivery failed');
		};
		const send = vi
			.spyOn(port2, 'postMessage')
			.mockImplementationOnce(fail)
			.mockImplementationOnce(fail);
		vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'], shouldClearNativeTimers: true });
		try {
			expect(() => store.retire()).toThrow('delivery failed');
			expect(store.retired).toBe(true);
			expect(list.getSnapshot().value).toBeUndefined();
			await vi.advanceTimersByTimeAsync(10_000);
			await vi.waitFor(() => expect(peer.retired).toBe(true));
			send.mockClear();
			await vi.advanceTimersByTimeAsync(30_000);
			expect(send).not.toHaveBeenCalled();
		} finally {
			send.mockRestore();
			vi.useRealTimers();
		}
	});

	it('clears the tab and keeps retrying when retirement confirmations fail', async () => {
		const owner = createDataOwner({ transport: createServer().transport, fence: 'explicit' });
		await owner.activate('ada');
		const tab = closingTab(owner);
		const list = tab.store.read(todos);
		await observed(list);
		vi.useFakeTimers({
			toFake: ['setTimeout', 'clearTimeout'],
			shouldClearNativeTimers: true,
		});
		try {
			tab.failNextDelivery();
			expect(() => tab.store.retire()).toThrow('delivery failed');
			expect(tab.store.retired).toBe(true);
			expect(list.getSnapshot().value).toBeUndefined();
			tab.failNextDelivery();
			await vi.advanceTimersByTimeAsync(5_000);
			const delivered = vi.fn();
			tab.afterNextDelivery(delivered);
			await vi.advanceTimersByTimeAsync(30_000);
			expect(delivered).toHaveBeenCalled();
			delivered.mockClear();
			tab.afterNextDelivery(delivered);
			await vi.advanceTimersByTimeAsync(30_000);
			expect(delivered).not.toHaveBeenCalled();
		} finally {
			vi.useRealTimers();
		}
	});

	it('finishes a pending read when the port cannot send sign-out or cancellation', async () => {
		const owner = createDataOwner({
			transport: (_, _signal, show) => {
				show!([]);
				return new Promise(() => {});
			},
		});
		const { store, port1, port2 } = connectedTab(owner);
		closers.push(() => owner.disconnect(port1));
		const list = store.read(todos);
		const pending = store.prefetch(todos, undefined);
		await vi.waitFor(() => expect(list.getSnapshot().preview).toBe(true));

		// The broken port cannot confirm sign-out. Keep its retries on this clock.
		vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'], shouldClearNativeTimers: true });
		const send = vi.spyOn(port2, 'postMessage').mockImplementation(() => {
			throw new Error('port closed');
		});
		try {
			expect(() => store.retire()).toThrow('port closed');
			await pending;
			expect(list.getSnapshot().value).toBeUndefined();
		} finally {
			send.mockRestore();
			vi.useRealTimers();
		}
	});

	it('keeps a pending read alive after a heartbeat reply fails', async () => {
		vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'Date'] });
		try {
			const answer = Promise.withResolvers<DataReply>();
			const owner = createDataOwner({
				fence: 'explicit',
				transport: (_, _signal, show) => {
					show!([]);
					return answer.promise;
				},
			});
			await owner.activate('ada');
			const tab = closingTab(owner);
			const list = tab.store.read(todos);
			closers.push(list.subscribe(() => {}));
			await vi.waitFor(() => expect(list.getSnapshot().preview).toBe(true));
			tab.failNextDelivery();
			expect(() => vi.advanceTimersByTime(10_000)).toThrow('delivery failed');
			await vi.advanceTimersByTimeAsync(60_000);
			answer.resolve({ ok: true, value: [{ id: 'a', title: 'Reef', done: false }] });
			await vi.waitFor(() => expect(list.getSnapshot().value?.[0]?.title).toBe('Reef'));
			await tab.store.dispose();
		} finally {
			vi.useRealTimers();
		}
	});

	it('finishes retirement without retrying forever after the owner confirms it', async () => {
		const owner = createDataOwner({ transport: createServer().transport, fence: 'explicit' });
		await owner.activate('ada');
		const tab = closingTab(owner);
		await observed(tab.store.read(todos));
		// Start this clock after admission so retirement can finish any scheduled cleanup.
		vi.useFakeTimers({
			toFake: ['setTimeout', 'clearTimeout'],
			shouldClearNativeTimers: true,
			loopLimit: 100,
		});
		try {
			const delivered = vi.fn();
			tab.afterNextDelivery(delivered);
			const retired = tab.store.retire();
			await vi.waitFor(() => expect(delivered).toHaveBeenCalled());
			await retired;
			vi.runAllTimers();
			expect(tab.store.retired).toBe(true);
		} finally {
			vi.useRealTimers();
		}
	});

	it('stops the heartbeat when the tab freezes during the owner’s reply', async () => {
		vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'Date'] });
		try {
			let current!: AbortSignal;
			const owner = createDataOwner({
				transport: createServer().transport,
				fence: true,
				async *listen(_, signal) {
					current = signal;
					yield {};
					await new Promise((resolve) => signal.addEventListener('abort', resolve));
				},
			});
			const tab = closingTab(owner);
			const feed = listen(tab.store, todoChanges);
			closers.push(feed.subscribe(() => {}));
			await vi.waitFor(() => expect(feed.getSnapshot().status).toBe('live'));
			const first = current;
			tab.afterNextDelivery(() => document.dispatchEvent(new Event('freeze')));
			// Once the heartbeat stops, the owner drops this silent tab’s feed.
			try {
				await vi.advanceTimersByTimeAsync(60_000);
				expect(first.aborted).toBe(true);
			} finally {
				document.dispatchEvent(new Event('resume'));
			}
			await vi.waitFor(() => {
				expect(feed.getSnapshot().status).toBe('live');
				expect(current.aborted).toBe(false);
			});
			await tab.store.dispose();
		} finally {
			vi.useRealTimers();
		}
	});

	it('announces nested writes to observing tabs in the same order', async () => {
		const server = createServer();
		const owner = createDataOwner({
			fence: true,
			async transport(request, signal) {
				const reply = await server.transport(request, signal);
				if (request.kind === 'write') throw new Error('reply lost');
				return reply;
			},
		});
		const first = closingTab(owner);
		const second = closingTab(owner);
		const one = await observed(first.store.read(todos));
		const two = await observed(second.store.read(todos));
		const writer = closingTab(owner);
		const other = closingTab(owner);
		await observed(writer.store.read(todos));
		await observed(other.store.read(todos));
		other.hold();
		const later = other.store.write(setDone, { id: 'a', done: true });
		await new Promise((resolve) => setImmediate(resolve));
		first.afterNextDelivery(other.release);
		const earlier = writer.store.write(setDone, { id: 'a', done: false });
		await Promise.all([
			expect(earlier).rejects.toBeInstanceOf(DataUncertainError),
			expect(later).rejects.toBeInstanceOf(DataUncertainError),
		]);
		await vi.waitFor(() =>
			expect([done(one), done(two), server.rows[0]!.done]).toEqual([true, true, true]),
		);
	});

	it('reports a queued delivery failure to the writer whose edit failed', async () => {
		const server = createServer();
		const owner = createDataOwner({ fence: true, transport: server.transport });
		const first = closingTab(owner);
		const second = closingTab(owner);
		const peer = closingTab(owner);
		await observed(peer.store.read(todos));
		second.hold();
		const buffered = second.store.write(addTodo, { title: 'Second' });
		await new Promise((resolve) => setImmediate(resolve));
		peer.afterNextDelivery(() => {
			peer.failNextDelivery();
			second.release();
		});
		await Promise.all([
			first.store.write(addTodo, { title: 'First' }),
			expect(buffered).rejects.toBeInstanceOf(DataUncertainError),
		]);
		expect(server.rows.map((todo) => todo.title)).toEqual(['Tides', 'First']);
	});

	it('drops unsent edits if a port changes accounts during delivery', async () => {
		const server = createServer();
		const owner = createDataOwner({ fence: true, transport: server.transport });
		const first = closingTab(owner);
		const second = closingTab(owner);
		const peer = closingTab(owner);
		await observed(peer.store.read(todos));
		const replacement = bufferedTab(owner, 'grace');
		second.hold();
		const buffered = second.store.write(addTodo, { title: 'Second' });
		await new Promise((resolve) => setImmediate(resolve));
		peer.afterNextDelivery(() => {
			second.release();
			replacement.release();
		});
		const edits = [first.store.write(addTodo, { title: 'First' }), buffered];
		await Promise.all(edits.map((edit) => expect(edit).rejects.toBeInstanceOf(DataRetiredError)));
		const list = await observed(replacement.store.read(todos));
		expect(list().map((todo) => todo.title)).toEqual(['Tides']);
	});

	it('shares a queued write with a peer waiting on the same account check', async () => {
		const answer = Promise.withResolvers<DataReply>();
		const owner = createDataOwner({ fence: true, transport: () => answer.promise });
		const first = bufferedTab(owner);
		const peer = bufferedTab(owner);
		await peer.store.publish(todos, undefined, [{ id: 'a', title: 'Tides', done: false }]);
		const list = peer.store.read(todos);
		closers.push(list.subscribe(() => {}));
		const change = first.store.write(setDone, { id: 'a', done: true }).catch((error) => error);
		await new Promise((resolve) => setImmediate(resolve));
		first.release();
		peer.release();
		await vi.waitFor(() => expect(list.getSnapshot().value?.[0]?.done).toBe(true));
		answer.resolve({ ok: false, code: 'missing' });
		await change;
		await vi.waitFor(() => expect(list.getSnapshot().value?.[0]?.done).toBe(false));
	});

	it('rejects an old port after a failed sign-in and a return to the same account', async () => {
		const server = createServer();
		const owner = createDataOwner({ transport: server.transport, fence: true });
		const old = closingTab(owner);
		await observed(old.store.read(todos));
		old.hold();
		void old.store.write(addTodo, { title: 'Old' }).catch(() => {});
		await new Promise((resolve) => setImmediate(resolve));
		// The failed sign-in retires the old port but leaves the account on disk unchanged.
		const opening = vi.spyOn(indexedDB, 'open').mockImplementationOnce(() => {
			throw new Error('storage unavailable');
		});
		try {
			closingTab(owner, 'grace');
			await vi.waitFor(() => expect(old.store.retired).toBe(true));
		} finally {
			opening.mockRestore();
		}
		const current = closingTab(owner);
		await observed(current.store.read(todos));
		old.release();
		await current.store.write(addTodo, { title: 'Current' });
		expect(server.rows.map((row) => row.title)).toEqual(['Tides', 'Current']);
	});

	it.each([
		[true, 'after admission'],
		['explicit', 'after admission'],
		['explicit', 'during admission'],
		[true, 'during another admission'],
	] as const)(
		'keeps a read and feed requested before the first tab leaves with fence %s %s',
		async (fence, timing) => {
			const answer = Promise.withResolvers<DataReply>();
			let readSignal!: AbortSignal;
			let feedSignal!: AbortSignal;
			const owner = createDataOwner({
				fence,
				transport: ({ name }, signal, show) => {
					if (name !== todos.name) return Promise.resolve({ ok: true, value: [] });
					readSignal ??= signal;
					show!([]);
					return answer.promise;
				},
				async *listen(_, signal) {
					feedSignal ??= signal;
					yield {};
					await new Promise((resolve) => signal.addEventListener('abort', resolve));
				},
			});
			if (fence === 'explicit') await owner.activate('ada');
			const first = closingTab(owner);
			await observed(first.store.read(todos));
			const feed = listen(first.store, todoChanges);
			closers.push(feed.subscribe(() => {}));
			await vi.waitFor(() => expect(feed.getSnapshot().status).toBe('live'));
			const other = timing === 'during another admission' ? bufferedTab(owner) : undefined;
			const peer = bufferedTab(owner);
			other?.afterNextDelivery(first.disconnect);
			if (timing === 'during admission') peer.afterNextDelivery(first.disconnect);
			if (timing === 'after admission') {
				peer.release();
				await observed(peer.store.read({ ...todos, name: 'other' }));
				peer.hold();
			}
			const list = peer.store.read(todos);
			const updates = listen(peer.store, todoChanges);
			closers.push(
				list.subscribe(() => {}),
				updates.subscribe(() => {}),
			);
			await new Promise((resolve) => setImmediate(resolve));
			// The host can report closure from inside the owner's first reply,
			// after the peer was admitted but before its requests have run.
			other?.release();
			peer.release();
			if (timing === 'after admission') {
				if (fence === 'explicit') first.disconnect();
				else await first.store.dispose();
			}
			await vi.waitFor(() => expect(updates.getSnapshot().status).toBe('live'));
			expect(readSignal.aborted).toBe(false);
			expect(feedSignal.aborted).toBe(false);
			answer.resolve({ ok: true, value: [{ id: 'a', title: 'Reef', done: false }] });
			await vi.waitFor(() => expect(list.getSnapshot().value?.[0]?.title).toBe('Reef'));
			peer.disconnect();
			expect(feedSignal.aborted).toBe(true);
		},
	);

	it('finishes a queued write when the preceding heartbeat discovers a closed port', async () => {
		vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
		try {
			const server = createServer();
			const owner = createDataOwner({ transport: server.transport, fence: 'explicit' });
			await owner.activate('ada');
			const tab = bufferedTab(owner);
			await vi.advanceTimersByTimeAsync(10_000);
			void tab.store.write(setDone, { id: 'a', done: true }).catch(() => {});
			// Deliver both messages before the owner answers the first.
			await new Promise((resolve) => setImmediate(resolve));
			tab.lose();
			await vi.waitFor(() => expect(server.rows[0]!.done).toBe(true));
		} finally {
			vi.useRealTimers();
		}
	});

	it('retires the remaining peer and stops its shared read when retirement discovers a closed port', async () => {
		let signal!: AbortSignal;
		const owner = createDataOwner({
			fence: 'explicit',
			transport: (_, abort, show) => {
				signal ??= abort;
				show!([]);
				return new Promise(() => {});
			},
		});
		await owner.activate('ada');
		const first = closingTab(owner);
		await observed(first.store.read(todos));
		const peer = closingTab(owner);
		await observed(peer.store.read(todos));
		first.lose();
		await owner.activate(null);
		expect(peer.store.retired).toBe(true);
		expect(signal.aborted).toBe(true);
	});

	it('stops a shared feed when checking silent tabs discovers a closed port', async () => {
		vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'Date'] });
		try {
			let signal!: AbortSignal;
			const owner = createDataOwner({
				transport: unshared,
				async *listen(_, abort) {
					signal ??= abort;
					yield {};
					await new Promise((resolve) => abort.addEventListener('abort', resolve));
				},
			});
			const first = closingTab(owner);
			const peer = closingTab(owner);
			for (const tab of [first, peer]) {
				const feed = listen(tab.store, todoChanges);
				closers.push(feed.subscribe(() => {}));
				await vi.waitFor(() => expect(feed.getSnapshot().status).toBe('live'));
			}
			peer.hold();
			document.dispatchEvent(new Event('freeze'));
			first.lose();
			await vi.advanceTimersByTimeAsync(25_000);
			expect(signal.aborted).toBe(true);
		} finally {
			vi.useRealTimers();
		}
	});

	it.each([false, true])(
		'keeps buffered requests when starting a port fails with fence %s',
		async (fence) => {
			let receive!: (event: { data: unknown }) => void;
			let deliver!: typeof receive;
			const buffered: unknown[] = [];
			let ready = false;
			let running = false;
			const host: OwnerPort = {
				addEventListener: (_, listener) => {
					receive = listener;
				},
				postMessage: (data) => deliver({ data }),
				start() {
					for (const data of buffered.splice(0)) receive({ data });
					if (!ready) throw new Error('interrupted');
					running = true;
				},
			};
			vi.stubGlobal(
				'SharedWorker',
				class extends EventTarget {
					port: OwnerPort = {
						addEventListener: (_, listener) => {
							deliver = listener;
						},
						postMessage(data) {
							if (running) receive({ data });
							else buffered.push(data);
						},
					};
				},
			);
			const owner = createDataOwner({
				fence,
				transport: async ({ name }) => ({
					ok: true,
					value: [{ id: name, title: name, done: false }],
				}),
			});
			const store = createReplica(sharedOwner('ada'), replicaOptions);
			closers.push(
				() => void store.dispose(),
				() => owner.disconnect(host),
			);
			const first = store.read(todos);
			closers.push(first.subscribe(() => {}));
			await new Promise((resolve) => setImmediate(resolve));
			expect(() => owner.connect(host)).toThrow('interrupted');
			ready = true;
			owner.connect(host);
			expect((await observed(store.read({ ...todos, name: 'second' })))()[0]!.title).toBe('second');
			await vi.waitFor(() => expect(first.getSnapshot().value?.[0]?.title).toBe(todos.name));
		},
	);

	it('serves each tab that connects to the worker', async () => {
		const server = createServer();
		serveDataOwner({ transport: server.transport });
		vi.stubGlobal(
			'SharedWorker',
			class extends EventTarget {
				port: MessagePort;
				constructor() {
					super();
					const channel = new MessageChannel();
					globalThis.dispatchEvent(new MessageEvent('connect', { ports: [channel.port1] }));
					this.port = channel.port2;
					closers.push(() => (channel.port1.close(), channel.port2.close()));
				}
			},
		);
		const store = createReplica(sharedOwner('ada')!, replicaOptions);
		const list = await observed(store.read(todos, undefined));
		expect(list()[0]!.title).toBe('Tides');
		expect(server.log).toEqual(['list']);
	});

	it('preserves an explicit peer’s cache when a replica retires with a queued save', async () => {
		const server = createServer();
		const backing = memoryStorage();
		let commits = 0;
		const storage = {
			...backing,
			async commit(...args: Parameters<typeof backing.commit>) {
				commits++;
				await backing.commit(...args);
			},
		};
		const persist = (account: string) => ({
			storage,
			partition: account,
			key: 'a session secret of at least sixteen bytes',
			budget: 4096,
		});
		let owner = createDataOwner({ transport: server.transport, fence: 'explicit', persist });
		const held: Array<() => void> = [];
		vi.stubGlobal(
			'SharedWorker',
			class extends EventTarget {
				port: OwnerPort;
				constructor() {
					super();
					const channel = new MessageChannel();
					owner.connect(channel.port1);
					this.port = {
						postMessage(message) {
							if ((message as { t?: string }).t === 'retire')
								held.push(() => channel.port2.postMessage(message));
							else channel.port2.postMessage(message);
						},
						addEventListener: (type, listener) => channel.port2.addEventListener(type, listener),
						start: () => channel.port2.start(),
						close: () => channel.port2.close(),
					};
					closers.push(() => (channel.port1.close(), channel.port2.close()));
				}
			},
		);
		await owner.activate('ada');
		const open = () =>
			createReplica(sharedOwner('ada'), { ...replicaOptions, persist: persist('ada') });
		const first = open();
		const retiring = open();
		await observed(first.read(todos));
		await vi.waitFor(() => expect(commits).toBeGreaterThan(0));
		const before = commits;
		try {
			await retiring.publish(todos, undefined, [{ id: 'a', title: 'Latest', done: false }]);
			await retiring.retire();
			await vi.waitFor(() => expect(commits).toBeGreaterThan(before));
			expect(first.retired).toBe(false);
			owner = createDataOwner({ transport: unshared, fence: 'explicit', persist });
			expect((await observed(open().read(todos)))()[0]!.title).toBe('Latest');
		} finally {
			for (const deliver of held.splice(0)) deliver();
			await new Promise((resolve) => setImmediate(resolve));
		}
	});

	/** Deliver everything the tab sent, then close its port while the account check is pending. */
	function pendingAdmission(owner: DataOwner, account = 'ada', persist?: PersistOptions) {
		const held: unknown[] = [];
		let deliver!: (event: { data: unknown }) => void;
		const lost: OwnerPort = {
			addEventListener: (_, receive) => (deliver = receive),
			postMessage: vi.fn(),
		};
		owner.connect(lost);
		vi.stubGlobal(
			'SharedWorker',
			class extends EventTarget {
				port = { addEventListener() {}, postMessage: (data: unknown) => held.push(data) };
			},
		);
		const store = createReplica(sharedOwner(account), { ...replicaOptions, persist });
		closers.push(() => void store.dispose());
		return {
			store,
			async close() {
				// Store requests start after the caller's synchronous work.
				await new Promise((resolve) => setImmediate(resolve));
				for (const data of held) deliver({ data });
				owner.disconnect(lost);
			},
			sent: lost.postMessage,
		};
	}

	it('checks the account before applying a departed tab’s write and drops its queued read', async () => {
		const server = createServer();
		const owner = createDataOwner({ transport: server.transport, fence: 'explicit' });
		await owner.activate('ada');
		const wrong = pendingAdmission(owner, 'grace');
		void wrong.store.write(addTodo, { title: 'Wrong account' }).catch(() => {});
		await wrong.close();
		const tab = pendingAdmission(owner);
		closers.push(tab.store.read(todoPages).subscribe(() => {}));
		void tab.store.write(setDone, { id: 'a', done: true }).catch(() => {});
		await tab.close();
		await vi.waitFor(() => expect(server.rows[0]!.done).toBe(true));
		expect(server.rows).toEqual([{ id: 'a', title: 'Tides', done: true }]);
		expect(server.log.some((entry) => entry.startsWith('page '))).toBe(false);
		expect(tab.sent).not.toHaveBeenCalled();
	});

	it('keeps a save received before the port closes during admission', async () => {
		const storage = memoryStorage();
		const saved = vi.spyOn(storage, 'commit');
		const persist = {
			storage,
			partition: 'ada',
			key: 'a session secret of at least sixteen bytes',
			budget: 4096,
		};
		const owner = createDataOwner({ transport: unshared, fence: true, persist: () => persist });
		const tab = pendingAdmission(owner, 'ada', persist);
		await tab.store.publish(todos, undefined, [{ id: 'a', title: 'Latest', done: false }]);
		await tab.store.dispose();
		await tab.close();
		await vi.waitFor(() => expect(saved).toHaveBeenCalled());
		const offline = createDataStore({ transport: unshared, persist });
		closers.push(() => void offline.dispose());
		expect((await observed(offline.read(todos)))()[0]!.title).toBe('Latest');
	});

	it('records sign-out received before the port closes during admission', async () => {
		vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
		try {
			const peer = sharedWorkers(createServer().transport)('ada');
			closers.push(() => void peer.dispose());
			await observed(peer.read(todos));
			const owner = createDataOwner({ transport: unshared, fence: true });
			const tab = pendingAdmission(owner);
			await tab.store.retire();
			await tab.close();
			await vi.waitFor(() => expect(peer.retired).toBe(true));
		} finally {
			vi.useRealTimers();
		}
	});

	it('admits only the account explicitly activated by trusted owner code, including after logout', async () => {
		const server = createServer();
		const owner = createDataOwner({ transport: server.transport, fence: 'explicit' });
		vi.stubGlobal(
			'SharedWorker',
			class extends EventTarget {
				port: MessagePort;
				constructor() {
					super();
					const channel = new MessageChannel();
					owner.connect(channel.port1);
					this.port = channel.port2;
					closers.push(() => (channel.port1.close(), channel.port2.close()));
				}
			},
		);
		const open = (account: string) => createReplica(sharedOwner(account), replicaOptions);
		await owner.activate('ada');
		const ada = open('ada');
		const peer = open('ada');
		await observed(ada.read(todos));
		await observed(peer.read(todos));
		await ada.retire();
		expect(peer.retired).toBe(false);
		expect(await recordedExplicitAccount()).toEqual({ account: 'ada', generation: 1 });
		await owner.activate('grace');
		const grace = open('grace');
		await observed(grace.read(todos));
		const stale = open('ada');
		await vi.waitFor(() => expect(stale.retired).toBe(true));
		expect(grace.retired).toBe(false);
		expect(await recordedExplicitAccount()).toEqual({ account: 'grace', generation: 2 });
		await owner.activate(null);
		const late = open('grace');
		await vi.waitFor(() => expect(late.retired).toBe(true));
		expect(await recordedExplicitAccount()).toEqual({ account: null, generation: 3 });
	});

	for (const delivered of [true, false])
		it(`does not admit a newer owner’s grant after activation is revoked (${delivered ? 'delivered' : 'withheld'} broadcast)`, async () => {
			const channels: Array<{ onmessage: ((event: { data: number }) => void) | null }> = [];
			vi.stubGlobal(
				'BroadcastChannel',
				class {
					onmessage: ((event: { data: number }) => void) | null = null;
					constructor() {
						channels.push(this);
					}
					postMessage(data: number) {
						if (delivered)
							for (const channel of channels) if (channel !== this) channel.onmessage?.({ data });
					}
				},
			);
			const server = createServer();
			const first = createDataOwner({ transport: server.transport, fence: 'explicit' });
			const second = createDataOwner({ transport: server.transport, fence: 'explicit' });
			let current = first;
			vi.stubGlobal(
				'SharedWorker',
				class extends EventTarget {
					port: MessagePort;
					constructor() {
						super();
						const channel = new MessageChannel();
						current.connect(channel.port1);
						this.port = channel.port2;
						closers.push(() => (channel.port1.close(), channel.port2.close()));
					}
				},
			);
			const open = (owner: DataOwner, account: string) => (
				(current = owner),
				createReplica(sharedOwner(account), replicaOptions)
			);
			await first.activate('ada');
			await second.activate('grace');
			const late = open(first, 'grace');
			await vi.waitFor(() => expect(late.retired).toBe(true));
			const live = open(second, 'grace');
			expect((await observed(live.read(todos)))()[0]!.title).toBe('Tides');
		});

	it('keeps explicit activation pending until prior persistence clears, and fails closed on cleanup errors', async () => {
		const server = createServer();
		const backing = memoryStorage();
		let release!: () => void;
		let started!: () => void;
		let fail = false;
		const gate = new Promise<void>((resolve) => (release = resolve));
		const clearing = new Promise<void>((resolve) => (started = resolve));
		const storage = {
			...backing,
			async clear(partition: string) {
				started();
				await gate;
				if (fail) throw new Error('clear failed');
				await backing.clear(partition);
			},
		};
		const make = () =>
			createDataOwner({
				transport: server.transport,
				fence: 'explicit',
				persist: (account) => ({
					storage,
					partition: account,
					key: 'a session secret of at least sixteen bytes',
					budget: 4096,
				}),
			});
		let owner = make();
		vi.stubGlobal(
			'SharedWorker',
			class extends EventTarget {
				port: MessagePort;
				constructor() {
					super();
					const channel = new MessageChannel();
					owner.connect(channel.port1);
					this.port = channel.port2;
					closers.push(() => (channel.port1.close(), channel.port2.close()));
				}
			},
		);
		const open = (account: string) => createReplica(sharedOwner(account), replicaOptions);
		await owner.activate('ada');
		await observed(open('ada').read(todos));
		const activating = owner.activate('grace');
		await clearing;
		const grace = open('grace');
		await new Promise((resolve) => setTimeout(resolve, 10));
		expect(grace.retired).toBe(false);
		expect((await recordedExplicitAccount()).pending).toBe(true);
		fail = true;
		release();
		await expect(activating).rejects.toThrow('clear failed');
		await vi.waitFor(() => expect(grace.retired).toBe(true));
		owner = make();
		const afterCrash = open('grace');
		await vi.waitFor(() => expect(afterCrash.retired).toBe(true));
		expect((await recordedExplicitAccount()).account).toBe(null);
	});

	it('does not accept a global cache clear from an explicit replica port', async () => {
		const backing = memoryStorage();
		let clears = 0;
		const storage = {
			...backing,
			async clear(partition: string) {
				clears++;
				await backing.clear(partition);
			},
		};
		const owner = createDataOwner({
			transport: createServer().transport,
			fence: 'explicit',
			persist: (account) => ({
				storage,
				partition: account,
				key: 'a session secret of at least sixteen bytes',
			}),
		});
		await owner.activate('ada');
		const channel = new MessageChannel();
		owner.connect(channel.port1);
		closers.push(() => (channel.port1.close(), channel.port2.close()));
		const messages: any[] = [];
		channel.port2.addEventListener('message', ({ data }) => messages.push(data));
		channel.port2.start();
		channel.port2.postMessage({
			t: 'hello',
			account: 'ada',
			identity: contractIdentity(contracts),
		});
		await vi.waitFor(() => expect(messages).toContainEqual({ t: 'live' }));
		channel.port2.postMessage({ t: 'persist', id: 1, op: 'clear', args: [] });
		await vi.waitFor(() =>
			expect(messages).toContainEqual({ t: 'persisted', id: 1, value: undefined }),
		);
		expect(clears).toBe(0);
		expect((await recordedExplicitAccount()).account).toBe('ada');
	});

	it('keeps a write’s output and the read it returns as one object in the tab, when the owner validated both', async () => {
		// Schemas that return what they are given, as one that only checks does.
		const rename = write({
			name: 'todos.rename',
			input: schema<{ title: string }>(() => true),
			output: schema<TodoItem[]>(() => true),
		});
		const shared = [{ id: 'a', title: 'Renamed', done: false }];
		const owner = createDataOwner({
			transport: async (request) =>
				request.kind === 'write'
					? {
							ok: true,
							value: shared,
							refreshed: [{ name: 'todos.list', input: undefined, value: shared }],
						}
					: { ok: true, value: [{ id: 'a', title: 'Write', done: false }] },
			contracts: [...contracts, rename],
		});
		const channel = new MessageChannel();
		owner.connect(channel.port1);
		const store = createReplica(channel.port2, {
			...replicaOptions,
			contracts: [...contracts, rename],
		});
		closers.push(() => (void store.dispose(), channel.port1.close(), channel.port2.close()));
		const list = await observed(store.read(todos));
		const output = await store.write(rename, { title: 'Renamed' });
		await vi.waitFor(() => expect(list()[0]!.title).toBe('Renamed'));
		expect(output).toBe(list());
	});

	it('sends a reply as JSON text to a tab that reads it, and as objects to an earlier tab', async () => {
		const owner = createDataOwner({
			transport: async () => ({ ok: true, value: [{ id: 'a', title: 'Write' }] }),
		});
		/** A tab's port, saying in its hello whether it reads text, and what it hears. */
		const tab = (text: boolean) => {
			const channel = new MessageChannel();
			owner.connect(channel.port1);
			closers.push(() => (channel.port1.close(), channel.port2.close()));
			const heard: unknown[] = [];
			channel.port2.addEventListener('message', ({ data }) => heard.push(data));
			channel.port2.start();
			const identity = contractIdentity(contracts);
			channel.port2.postMessage(
				text
					? { t: 'hello', account: undefined, identity, text }
					: { t: 'hello', account: undefined, identity },
			);
			return { port: channel.port2, heard };
		};
		const earlier = tab(false);
		const current = tab(true);
		const request = { kind: 'read', name: 'todos.list', input: {} };
		earlier.port.postMessage({ t: 'request', id: 1, request, fresh: false, receipt: false });
		current.port.postMessage({ t: 'request', id: 1, request, fresh: false, receipt: false });
		const reply = { t: 'reply', id: 1, reply: { ok: true, value: [{ id: 'a', title: 'Write' }] } };
		await vi.waitFor(() => expect(earlier.heard).toContainEqual(expect.objectContaining(reply)));
		await vi.waitFor(() =>
			expect(
				current.heard.map((data) => (typeof data === 'string' ? JSON.parse(data) : data)),
			).toContainEqual(expect.objectContaining(reply)),
		);
		expect(current.heard.some((data) => typeof data === 'string')).toBe(true);
		expect(earlier.heard.some((data) => typeof data === 'string')).toBe(false);
	});

	it('does not restore a delayed prior-grant commit into a new same-account grant', async () => {
		const oldServer = createServer();
		oldServer.rows[0]!.title = 'old grant';
		const backing = memoryStorage();
		let release!: () => void;
		let started!: () => void;
		let finished!: () => void;
		const committed = new Promise<void>((resolve) => (finished = resolve));
		const held = new Promise<void>((resolve) => (started = resolve));
		const gate = new Promise<void>((resolve) => (release = resolve));
		let hold = true;
		let oldPartition = '';
		const channels: Array<{ onmessage: ((event: { data: number }) => void) | null }> = [];
		const notifications: Array<() => void> = [];
		const storage = {
			...backing,
			async commit(...args: Parameters<typeof backing.commit>) {
				const heldCommit = hold && args[1].some((item) => item.value !== undefined);
				if (heldCommit) {
					hold = false;
					oldPartition = args[0];
					started();
					await gate;
				}
				await backing.commit(...args);
				if (heldCommit) finished();
			},
		};
		const persist = (account: string) => ({
			storage,
			partition: account,
			key: 'a session secret of at least sixteen bytes',
			budget: 4096,
		});
		vi.stubGlobal(
			'BroadcastChannel',
			class {
				onmessage: ((event: { data: number }) => void) | null = null;
				constructor() {
					channels.push(this);
				}
				postMessage(data: number) {
					for (const channel of channels)
						if (channel !== this) notifications.push(() => channel.onmessage?.({ data }));
				}
			},
		);
		let owner = createDataOwner({ transport: oldServer.transport, fence: 'explicit', persist });
		vi.stubGlobal(
			'SharedWorker',
			class extends EventTarget {
				port: MessagePort;
				constructor() {
					super();
					const channel = new MessageChannel();
					owner.connect(channel.port1);
					this.port = channel.port2;
					closers.push(() => (channel.port1.close(), channel.port2.close()));
				}
			},
		);
		await owner.activate('ada');
		const old = createReplica(sharedOwner('ada'), { ...replicaOptions, persist: persist('ada') });
		await observed(old.read(todos));
		await held;
		owner = createDataOwner({ transport: unshared, fence: 'explicit', persist });
		await owner.activate('ada');
		release();
		await committed;
		const current = createReplica(sharedOwner('ada'), {
			...replicaOptions,
			persist: persist('ada'),
		});
		const handle = current.read(todos);
		closers.push(handle.subscribe(() => {}));
		await vi.waitFor(() => expect(handle.getSnapshot().status).toBe('error'));
		expect(handle.getSnapshot().value).toBeUndefined();
		expect(await backing.index(oldPartition)).toHaveLength(1);
		for (const notify of notifications.splice(0)) notify();
		await vi.waitFor(async () => expect(await backing.index(oldPartition)).toHaveLength(0));
	});

	it('does not let a delayed old-owner notification erase a reactivated account cache', async () => {
		const pending: Array<() => void> = [];
		const channels: any[] = [];
		vi.stubGlobal(
			'BroadcastChannel',
			class {
				onmessage: ((event: { data: number }) => void) | null = null;
				constructor() {
					channels.push(this);
				}
				postMessage(data: number) {
					for (const channel of channels)
						if (channel !== this) pending.push(() => channel.onmessage?.({ data }));
				}
			},
		);
		const server = createServer();
		const backing = memoryStorage();
		let clears = 0;
		let commits = 0;
		const storage = {
			...backing,
			async clear(partition: string) {
				clears++;
				await backing.clear(partition);
			},
			async commit(...args: Parameters<typeof backing.commit>) {
				commits++;
				await backing.commit(...args);
			},
		};
		const persist = (account: string) => ({
			storage,
			partition: account,
			key: 'a session secret of at least sixteen bytes',
			budget: 4096,
		});
		const make = () => createDataOwner({ transport: server.transport, fence: 'explicit', persist });
		let owner = make();
		vi.stubGlobal(
			'SharedWorker',
			class extends EventTarget {
				port: MessagePort;
				constructor() {
					super();
					const channel = new MessageChannel();
					owner.connect(channel.port1);
					this.port = channel.port2;
					closers.push(() => (channel.port1.close(), channel.port2.close()));
				}
			},
		);
		await owner.activate('ada');
		await observed(createReplica(sharedOwner('ada'), replicaOptions).read(todos));
		owner = make();
		await owner.activate('ada');
		const fresh = createReplica(sharedOwner('ada'), { ...replicaOptions, persist: persist('ada') });
		await observed(fresh.read(todos));
		await vi.waitFor(() => expect(commits).toBeGreaterThan(0));
		const before = clears;
		for (const deliver of pending.splice(0)) deliver();
		await new Promise((resolve) => setTimeout(resolve, 20));
		expect(clears).toBe(before);
		owner = createDataOwner({ transport: unshared, fence: 'explicit', persist });
		const offline = createReplica(sharedOwner('ada'), {
			...replicaOptions,
			persist: persist('ada'),
		});
		expect((await observed(offline.read(todos)))()[0]!.title).toBe('Tides');
	});

	it('isolates explicit grants and cache partitions from a still-open legacy owner', async () => {
		const server = createServer();
		const backing = memoryStorage();
		let commits = 0;
		const storage = {
			...backing,
			async commit(...args: Parameters<typeof backing.commit>) {
				commits++;
				await backing.commit(...args);
			},
		};
		// Values save on the next host task: the owner below is replaced without being disposed.
		const persist = (account: string) => ({
			storage,
			partition: account,
			key: 'a session secret of at least sixteen bytes',
			budget: 4096,
			delay: 0,
		});
		let explicit = createDataOwner({ transport: server.transport, fence: 'explicit', persist });
		vi.stubGlobal(
			'SharedWorker',
			class extends EventTarget {
				port: MessagePort;
				constructor() {
					super();
					const channel = new MessageChannel();
					explicit.connect(channel.port1);
					this.port = channel.port2;
					closers.push(() => (channel.port1.close(), channel.port2.close()));
				}
			},
		);
		await explicit.activate('ada');
		const first = createReplica(sharedOwner('ada'), { ...replicaOptions, persist: persist('ada') });
		const peer = createReplica(sharedOwner('ada'), { ...replicaOptions, persist: persist('ada') });
		await observed(first.read(todos));
		const peerValue = await observed(peer.read(todos));
		await vi.waitFor(() => expect(commits).toBeGreaterThan(0));
		await first.dispose();
		expect(peer.retired).toBe(false);
		expect(peerValue()[0]!.title).toBe('Tides');
		const savedBeforeUpdate = commits;
		await peer.publish(todos, undefined, [{ ...peerValue()[0]!, title: 'Peer latest' }]);
		await vi.waitFor(() => expect(commits).toBeGreaterThan(savedBeforeUpdate));
		const legacy = createDataOwner({ transport: server.transport, fence: true, persist });
		const channel = new MessageChannel();
		legacy.connect(channel.port1);
		closers.push(() => (channel.port1.close(), channel.port2.close()));
		channel.port2.start();
		channel.port2.postMessage({
			t: 'hello',
			account: 'grace',
			identity: contractIdentity(contracts),
		});
		await vi.waitFor(async () => expect((await recordedAccount()).account).toBe('grace'));
		await createDataStore({ transport: unshared, persist: persist('ada') }).retire();
		expect((await recordedExplicitAccount()).account).toBe('ada');
		explicit = createDataOwner({ transport: unshared, fence: 'explicit', persist });
		const restarted = createReplica(sharedOwner('ada'), {
			...replicaOptions,
			persist: persist('ada'),
		});
		expect((await observed(restarted.read(todos)))()[0]!.title).toBe('Peer latest');
	});

	it('publishes at most one grant when trusted owners activate concurrently', async () => {
		const first = createDataOwner({ transport: createServer().transport, fence: 'explicit' });
		const second = createDataOwner({ transport: createServer().transport, fence: 'explicit' });
		const results = await Promise.allSettled([first.activate('ada'), second.activate('grace')]);
		const record = await recordedExplicitAccount();
		expect(['ada', 'grace']).toContain(record.account);
		expect(record.pending).toBeUndefined();
		expect(results.filter((result) => result.status === 'fulfilled').length).toBeGreaterThanOrEqual(
			1,
		);
		const port = new MessageChannel();
		first.connect(port.port1);
		closers.push(() => (port.port1.close(), port.port2.close()));
		const messages: any[] = [];
		port.port2.addEventListener('message', ({ data }) => messages.push(data));
		port.port2.start();
		port.port2.postMessage({
			t: 'hello',
			account: record.account === 'ada' ? 'grace' : 'ada',
			identity: contractIdentity(contracts),
		});
		await vi.waitFor(() => expect(messages).toContainEqual({ t: 'retired' }));
	});

	it('retires every tab of an account once another account signs in', async () => {
		const server = createServer();
		let release!: () => void;
		const open = sharedWorkers(async (request, signal) => {
			if (request.kind === 'write') await new Promise<void>((resolve) => (release = resolve));
			return server.transport(request, signal);
		});
		const [first, second] = [open('ada'), open('ada')];
		const one = first.read(todos, undefined);
		await observed(one);
		await observed(second.read(todos, undefined));
		const pending = first.write(setDone, { id: 'a', done: true }).catch((error: unknown) => error);
		await vi.waitFor(() => expect(release).toBeTypeOf('function'));

		const other = open('grace');
		await observed(other.read(todos, undefined));
		await vi.waitFor(() => expect([first.retired, second.retired]).toEqual([true, true]));
		expect(one.getSnapshot().status).toBe('pending');
		// The write's reply, arriving after the sign-in, reaches no tab of the old account.
		release();
		expect(await pending).toBeInstanceOf(DataRetiredError);
		expect(other.retired).toBe(false);
		expect(await recordedAccount()).toEqual({ account: 'grace', generation: 2 });
	});

	it('signs the account out in every tab, and records it', async () => {
		const server = createServer();
		const open = sharedWorkers(server.transport);
		const [first, second] = [open('ada'), open('ada')];
		await observed(second.read(todos, undefined));
		await first.retire();
		await vi.waitFor(() => expect(second.retired).toBe(true));
		expect(await recordedAccount()).toEqual({ account: null, generation: 2 });

		// Signing in again starts a new generation, served by the same worker.
		const again = open('ada');
		await observed(again.read(todos, undefined));
		expect(await recordedAccount()).toEqual({ account: 'ada', generation: 3 });
	});

	it('never lets a late sign-out undo a newer sign-in', async () => {
		const server = createServer();
		const open = sharedWorkers(server.transport);
		const old = open('ada');
		await observed(old.read(todos, undefined));
		// Another account signed in, and its announcement has not reached this owner yet.
		await recordAccount({ account: 'grace', generation: 2 });
		await old.retire();
		await new Promise((resolve) => setTimeout(resolve, 20));
		expect(await recordedAccount()).toEqual({ account: 'grace', generation: 2 });
	});

	it('keeps a tab working on its own store when the account cannot be recorded, and tries again for the next', async () => {
		const server = createServer();
		const own: string[] = [];
		const open = sharedWorkers(server.transport, (request, signal) => {
			own.push(request.name);
			return server.transport(request, signal);
		});
		const working = indexedDB;
		vi.stubGlobal('indexedDB', {
			open() {
				throw new DOMException('storage is unavailable', 'UnknownError');
			},
		});
		const alone = open('ada');
		await observed(alone.read(todos, undefined));
		expect(own).toEqual(['todos.list']);
		vi.stubGlobal('indexedDB', working);
		const tab = open('ada');
		await observed(tab.read(todos, undefined));
		expect(own).toEqual(['todos.list']);
		expect(await recordedAccount()).toEqual({ account: 'ada', generation: 1 });
	});

	it('shows nothing in a tab resuming from being frozen until its account is confirmed', async () => {
		const server = createServer();
		const open = sharedWorkers(server.transport);
		const tab = open('ada');
		const list = tab.read(todos, undefined);
		await observed(list);

		document.dispatchEvent(new Event('freeze'));
		expect(list.getSnapshot().status).toBe('pending');
		document.dispatchEvent(new Event('resume'));
		await vi.waitFor(() => expect(list.getSnapshot().status).toBe('ready'));
		// Confirmed, not reloaded.
		expect(server.log).toEqual(['list']);

		document.dispatchEvent(new Event('freeze'));
		await observed(open('grace').read(todos, undefined));
		document.dispatchEvent(new Event('resume'));
		await vi.waitFor(() => expect(tab.retired).toBe(true));
		expect(list.getSnapshot().status).toBe('pending');
	});

	it('asks the owner again until it confirms a sign-out', async () => {
		vi.useFakeTimers();
		try {
			const channel = new MessageChannel();
			const received: string[] = [];
			channel.port1.onmessage = ({ data }) => received.push(data.t);
			closers.push(() => (channel.port1.close(), channel.port2.close()));
			const store = createReplica(channel.port2, replicaOptions);
			void store.retire();
			await vi.advanceTimersByTimeAsync(0);
			const retires = () => received.filter((type) => type === 'retire');
			expect(retires()).toEqual(['retire']);
			await vi.advanceTimersByTimeAsync(5_000);
			expect(retires()).toEqual(['retire', 'retire']);
			channel.port1.postMessage({ t: 'retired' });
			await vi.advanceTimersByTimeAsync(20_000);
			expect(retires()).toEqual(['retire', 'retire']);
		} finally {
			vi.useRealTimers();
		}
	});

	/**
	 * A stand-in dedicated Worker: each page message carrying a port connects
	 * it to this worker's own owner, as `serveDataOwner` does in a real one.
	 */
	function dedicatedWorkers(transport: Transport) {
		const workers: Array<{
			name: string;
			terminated: boolean;
			ports: MessagePort[];
			fail(): void;
		}> = [];
		vi.stubGlobal(
			'Worker',
			class extends EventTarget {
				readonly owner = createDataOwner({ transport, fence: true });
				readonly record;
				constructor(_url: string, { name }: { name: string }) {
					super();
					this.record = {
						name,
						terminated: false,
						ports: [] as MessagePort[],
						fail: () => this.dispatchEvent(new Event('error')),
					};
					workers.push(this.record);
				}
				postMessage(_message: unknown, [port]: [MessagePort]) {
					this.owner.connect(port);
					this.record.ports.push(port);
					closers.push(() => port.close());
				}
				terminate() {
					this.record.terminated = true;
				}
			},
		);
		return workers;
	}

	it('runs the data worker as the page’s own dedicated Worker where SharedWorker is missing, one per partition', async () => {
		const server = createServer();
		const workers = dedicatedWorkers(server.transport);
		const open = (account: string) => {
			const store = createReplica(sharedOwner(account), replicaOptions);
			closers.push(() => void store.dispose());
			return store;
		};
		const [first, second] = [open('ada'), open('ada')];
		const lists = await Promise.all([first, second].map((store) => observed(store.read(todos))));
		// Both replicas of the partition share one worker, so its owner loads the list once.
		expect(lists.map((list) => list()[0]!.title)).toEqual(['Tides', 'Tides']);
		expect(server.log).toEqual(['list']);
		await observed(open('grace').read(todos));
		expect(workers.map((worker) => worker.name)).toEqual([
			'octane-data:10:ada',
			'octane-data:10:grace',
		]);
	});

	it('carries on as a local store when the dedicated data worker cannot load', async () => {
		const server = createServer();
		const workers = dedicatedWorkers(() => new Promise<DataReply>(() => {}));
		const store = createReplica(sharedOwner('bea'), {
			...replicaOptions,
			transport: server.transport,
		});
		closers.push(() => void store.dispose());
		workers[0]!.fail();
		expect((await observed(store.read(todos)))()[0]!.title).toBe('Tides');
		// The next replica starts a new worker rather than the one that failed.
		const next = createReplica(sharedOwner('bea'), replicaOptions);
		closers.push(() => void next.dispose());
		expect(workers).toHaveLength(2);
	});

	it('replaces a dedicated data worker that stops answering, without sending a write twice', async () => {
		vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'Date'] });
		try {
			const server = createServer();
			let hang = false;
			const workers = dedicatedWorkers((request, signal) =>
				hang ? new Promise<DataReply>(() => {}) : server.transport(request, signal),
			);
			const store = createReplica(sharedOwner('cy'), replicaOptions);
			closers.push(() => void store.dispose());
			const list = store.read(todos);
			await observed(list);
			// The worker stops answering with a write in flight.
			hang = true;
			const write = store.write(setDone, { id: 'a', done: true }).catch((error: unknown) => error);
			for (const port of workers[0]!.ports) port.close();
			await vi.advanceTimersByTimeAsync(20_000);
			hang = false;
			await vi.waitFor(() => expect(workers).toHaveLength(2));
			expect(workers[0]!.terminated).toBe(true);
			expect(await write).toBeInstanceOf(DataUncertainError);
			await list.refresh();
			expect(list.getSnapshot().status).toBe('ready');
			expect(writeCount(server.log)).toBe(0);
		} finally {
			vi.useRealTimers();
		}
	});

	it('serves a page that connects to the worker as a dedicated Worker', async () => {
		const server = createServer();
		// This worker's global alone, so owners other tests served do not hear the page.
		const listeners = new Map<string, (event: { ports: MessagePort[] }) => void>();
		vi.spyOn(globalThis, 'addEventListener').mockImplementation((type, listener) => {
			listeners.set(type, listener as never);
		});
		serveDataOwner({ transport: server.transport });
		vi.restoreAllMocks();
		vi.stubGlobal(
			'Worker',
			class extends EventTarget {
				postMessage(_message: unknown, ports: MessagePort[]) {
					listeners.get('message')!({ ports });
					closers.push(() => ports[0]!.close());
				}
			},
		);
		const store = createReplica(sharedOwner('dee'), replicaOptions);
		closers.push(() => void store.dispose());
		expect((await observed(store.read(todos)))()[0]!.title).toBe('Tides');
		expect(server.log).toEqual(['list']);
	});

	it('connects a tab to the worker named for its protocol and partition, or reports that it cannot', () => {
		vi.stubGlobal('Worker', undefined);
		expect(sharedOwner('ada')).toBeNull();
		const constructed: unknown[] = [];
		const port = new MessageChannel().port1;
		vi.stubGlobal(
			'SharedWorker',
			class extends EventTarget {
				port = port;
				constructor(...args: unknown[]) {
					super();
					constructed.push(args);
				}
			},
		);
		try {
			expect(sharedOwner('ada')).toBe(port);
			expect(constructed).toEqual([
				['/_octane/data-worker.js', { type: 'module', name: 'octane-data:10:ada' }],
			]);
			vi.stubGlobal(
				'SharedWorker',
				class extends EventTarget {
					constructor() {
						super();
						throw new DOMException('blocked', 'SecurityError');
					}
				},
			);
			expect(sharedOwner('ada')).toBeNull();
		} finally {
			vi.unstubAllGlobals();
			port.close();
		}
	});
});

describe('octane/data journal recovered through the owner', () => {
	/** A schema that accepts what `ok` accepts, recording `label` each time it runs. */
	const counted = <T>(calls: string[], label: string, ok: (value: any) => boolean) =>
		({
			'~standard': {
				version: 1,
				vendor: 'test',
				validate(value: unknown) {
					calls.push(label);
					return ok(value)
						? { value: value as T }
						: { issues: [{ message: `Expected ${label}`, path: [] }] };
				},
			},
		}) satisfies StandardSchema<unknown, T>;

	it('recovers a journaled write and reads its receipt as the worker validated them, without validating either on the page', async () => {
		const calls: string[] = [];
		/** One build's journal contracts, as the worker or a tab holds its own copy of them. */
		const build = (label: string) => {
			const note = write({
				name: 'note',
				input: counted<{ text: string }>(
					calls,
					`${label} input`,
					(v) => typeof v?.text === 'string',
				),
			});
			const receipt = read({
				name: 'receipt',
				input: counted<{ operationId: string }>(calls, `${label} receipt input`, () => true),
				output: counted<{ applied: boolean }>(
					calls,
					`${label} receipt`,
					(v) => typeof v?.applied === 'boolean',
				),
			});
			return { note, receipt, list: [...contracts, note, receipt] };
		};
		const storage = memoryStorage();
		const cache = (journal: ReturnType<typeof build>): PersistOptions => ({
			partition: 'ada',
			key: 'a session secret of at least sixteen bytes',
			storage,
			journal: { writes: [journal.note], receipt: journal.receipt },
		});
		const applied = new Set<string>();
		const log: string[] = [];
		const transport: Transport = async (request) => {
			log.push(request.name);
			if (request.kind === 'write') {
				applied.add(request.operationId!);
				throw new Error('connection reset after the server applied the write');
			}
			const { operationId } = request.input as { operationId: string };
			return { ok: true, value: { applied: applied.has(operationId) } };
		};
		/** A worker over the account's journal, and one tab. */
		const session = () => {
			const inWorker = build('worker');
			const owner = createDataOwner({
				transport,
				persist: () => cache(inWorker),
				contracts: inWorker.list,
			});
			const channel = new MessageChannel();
			owner.connect(channel.port1);
			const onPage = build('page');
			const store = createReplica(channel.port2, {
				...replicaOptions,
				persist: cache(onPage),
				contracts: onPage.list,
			});
			closers.push(() => (void store.dispose(), channel.port1.close(), channel.port2.close()));
			return { store, note: onPage.note, receipt: onPage.receipt };
		};

		const first = session();
		await expect(first.store.write(first.note, { text: 'Bring the maps' })).rejects.toBeInstanceOf(
			DataUncertainError,
		);
		await first.store.dispose();

		// The next session finds the write in the journal and settles it by its receipt.
		calls.length = 0;
		log.length = 0;
		const recovered = session();
		await vi.waitFor(() => expect(log).toEqual(['receipt']));
		await vi.waitFor(() => expect(calls).toContain('worker receipt'));
		await new Promise((resolve) => setTimeout(resolve, 20));
		// The worker validated the write's input and the receipt; the page validated neither.
		expect(calls.filter((call) => call.startsWith('page'))).toEqual([]);

		// An ordinary refresh of that immutable receipt shares the recovery lookup.
		const operationId = [...applied][0]!;
		const manual = recovered.store.read(recovered.receipt, { operationId });
		await manual.refresh();
		expect(manual.getSnapshot().value).toEqual({ applied: true });
		expect(log).toEqual(['receipt']);

		// Settled, it left the journal: the session after asks for nothing.
		log.length = 0;
		session();
		await new Promise((resolve) => setTimeout(resolve, 50));
		expect(log).toEqual([]);
	});
});

describe('owner invalidation', () => {
	const text = schema<string>((value) => typeof value === 'string');
	const tasks = read({
		name: 'tasks',
		input: text,
		output: text,
		tags: (project) => [project],
		fresh: 60_000,
	});
	const contracts = [tasks];
	function cache(delay = 0): PersistOptions {
		return {
			partition: 'tasks',
			key: 'a session secret of at least sixteen bytes',
			storage: memoryStorage(),
			delay,
		};
	}

	function connect(
		owner: DataOwner,
		persist?: PersistOptions,
		using: Parameters<typeof createReplica>[1]['contracts'] = contracts,
	) {
		let failures: Error[] = [];
		const { store } = connectedTab(
			owner,
			{ ...replicaOptions, contracts: using, persist },
			(port, incoming) => {
				return {
					addEventListener: (_, receive) => port.addEventListener('message', receive),
					start: () => port.start(),
					postMessage(message) {
						if (!incoming && failures.length) throw failures.shift()!;
						port.postMessage(message);
					},
				};
			},
		);
		return {
			store,
			failSends(...errors: Error[]) {
				failures = errors;
			},
		};
	}

	function observe(store: DataStore, project = 'one') {
		const handle = store.read(tasks, project);
		closers.push(handle.subscribe(() => {}));
		return handle;
	}

	function held() {
		const calls: Array<{ project: unknown; finish(value: string): void }> = [];
		const transport: Transport = ({ input }, _, preview) => {
			const { promise, resolve } = Promise.withResolvers<DataReply>();
			calls.push({ project: input, finish: (value) => resolve({ ok: true, value }) });
			preview?.('reading ' + calls.length);
			return promise;
		};
		return { calls, transport };
	}

	it('keeps the age of a shared load in the joining window and its saved copy', async () => {
		vi.useFakeTimers({ toFake: ['Date'] });
		closers.push(() => vi.useRealTimers());
		const item = read({ name: 'item', output: text, fresh: 5000, expire: 10_000 });
		const persist = cache();
		const { calls, transport } = held();
		const owner = createDataOwner({ transport, persist: () => persist });
		const first = connect(owner, undefined, [item]).store;
		const second = connect(owner, persist, [item]).store;
		const result = second.read(item);
		closers.push(result.subscribe(() => {}, { fetch: false }));
		const earlier = first.prefetch(item, undefined);
		await vi.waitFor(() => expect(calls[0]).toBeDefined());
		vi.setSystemTime(Date.now() + 4000);
		const later = second.prefetch(item, undefined);
		await vi.waitFor(() => expect(result.getSnapshot().preview).toBe(true));
		expect(calls).toHaveLength(1);
		vi.setSystemTime(Date.now() + 2000);
		calls[0]!.finish('shared');
		await Promise.all([earlier, later]);
		expect(result.getSnapshot()).toMatchObject({ value: 'shared', stale: true });
		await waitForSaved(persist, item, undefined, 'shared', true);
		vi.setSystemTime(Date.now() + 4001);
		expect((await savedSnapshot(persist, item, undefined)).value).toBeUndefined();
	});

	it('does not rejoin a request older than an expired local value', async () => {
		vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'Date'] });
		closers.push(() => vi.useRealTimers());
		const item = read({ name: 'item', output: text, expire: 5000, fresh: Infinity });
		const { calls, transport } = held();
		const owner = createDataOwner({ transport });
		const first = connect(owner, undefined, [item]).store.read(item);
		closers.push(first.subscribe(() => {}));
		await vi.waitFor(() => expect(first.getSnapshot().preview).toBe(true));
		const second = connect(owner, undefined, [item]).store;
		const shown = second.read(item);
		closers.push(shown.subscribe(() => {}, { fetch: false }));
		await second.publish(item, undefined, 'local');
		await vi.advanceTimersByTimeAsync(5001);
		expect(shown.getSnapshot().value).toBeUndefined();
		closers.push(shown.subscribe(() => {}));
		await vi.waitFor(() => expect(shown.getSnapshot().preview).toBe(true));
		for (const call of calls.slice(1)) call.finish('current');
		await vi.waitFor(() => expect(shown.getSnapshot().value).toBe('current'));
	});

	it('saves a large reply without sending it back after rejecting earlier replies', async () => {
		const persist = cache();
		const item = read({ name: 'item', fresh: Infinity, output: Todo.one });
		const row = { id: 'a', title: 'large'.repeat(1000), done: false };
		let valid = false;
		const owner = createDataOwner({
			persist: () => persist,
			transport: async () => ({ ok: true, value: valid ? row : {} }),
		});
		const { store, port2 } = connectedTab(owner, { ...replicaOptions, contracts: [item], persist });
		const handle = store.read(item);
		for (let i = 0; i < 2; i++) {
			await handle.refresh();
			expect(handle.getSnapshot().status).toBe('error');
			// Let the tab finish its pending saves before the next reply arrives.
			await new Promise<void>((resolve) => postHostTask(resolve));
		}

		valid = true;
		const sent = vi.spyOn(port2, 'postMessage');
		await handle.refresh();
		await store.dispose();
		await waitForSaved(persist, item, undefined, row, false);
		// Even all the tab's messages together should be smaller than the title alone.
		expect(JSON.stringify(sent.mock.calls).length).toBeLessThan(row.title.length);
	});

	it('saves a shared reply when another window rejects it and closes', async () => {
		const persist = cache();
		const row = { id: 'a', title: 'saved', done: false };
		const checking = Promise.withResolvers<void>(),
			release = Promise.withResolvers<void>();
		const accept = read({
			name: 'item',
			fresh: Infinity,
			output: {
				'~standard': {
					version: 1 as const,
					vendor: 'test',
					async validate(value: unknown) {
						checking.resolve();
						await release.promise;
						return Todo.one['~standard'].validate(value);
					},
				},
			},
		});
		const reject = read({ name: 'item', fresh: Infinity, output: schema<TodoItem>(() => false) });
		const owner = createDataOwner({
			persist: () => persist,
			transport: async ({ name }) => ({ ok: true, value: name === tasks.name ? 'ready' : row }),
		});
		const first = connect(owner, persist, [reject, tasks]).store;
		const second = connect(owner, persist, [accept, tasks]).store;
		const waiting = second.read(accept);
		await second.prefetch(tasks, 'joined');
		// The second tab receives the same reply as a peer and finishes checking it later.
		const loaded = first.prefetch(reject, undefined);
		await checking.promise;
		try {
			await loaded;
			expect(first.read(reject).getSnapshot().status).toBe('error');
			await first.dispose();
		} finally {
			release.resolve();
		}
		await vi.waitFor(() => expect(waiting.getSnapshot().value).toEqual(row));
		await waitForSaved(persist, accept, undefined, row, false);
	});

	it('accepts a newer broadcast when the previous one finishes validation first', async () => {
		const pending = [Promise.withResolvers<void>(), Promise.withResolvers<void>()];
		const started = [Promise.withResolvers<void>(), Promise.withResolvers<void>()];
		const slow = {
			...tasks,
			output: {
				'~standard': {
					version: 1 as const,
					vendor: 'test',
					async validate(raw: unknown) {
						const i = Number(raw);
						started[i]!.resolve();
						await pending[i]!.promise;
						return { value: String(raw) };
					},
				},
			},
		};
		let next = 0;
		const owner = createDataOwner({ transport: async () => ({ ok: true, value: String(next++) }) });
		const receiver = connect(owner, undefined, [slow]).store;
		const value = receiver.read(slow, 'one');
		const sender = connect(owner).store;
		await sender.prefetch(tasks, 'one');
		await started[0]!.promise;
		await sender.read(tasks, 'one').refresh();
		await started[1]!.promise;
		pending[0]!.resolve();
		await vi.waitFor(() => expect(value.getSnapshot().value).toBe('0'));
		pending[1]!.resolve();
		await vi.waitFor(() => expect(value.getSnapshot().value).toBe('1'));
	});

	it.each(['shared', 'per page'])(
		'reloads invalidated pages with matching margins (%s tags)',
		async (tags) => {
			const page = view({
				name: 'page',
				of: Todo,
				order: [['id', 'asc']],
				limit: 1,
				max: 2,
				tags: tags === 'shared' ? ['todos'] : (input) => ['page' + (input?.offset ?? 0)],
				fresh: Infinity,
			});
			const old = Promise.withResolvers<void>();
			let reads = 0;
			const owner = createDataOwner({
				async transport(request) {
					if (request.name === tasks.name) return { ok: true, value: 'ready' };
					const first = ++reads === 1;
					if (first) await old.promise;
					return {
						ok: true,
						value: [
							{ id: 'a', title: 'a', done: false },
							{ id: 'b', title: first ? 'old' : 'current', done: false },
						],
					};
				},
			});
			const open = () => connect(owner, undefined, [page, tasks]).store;
			const a = open(),
				b = open();
			const one = { offset: 0, limit: 1 },
				two = { offset: 1, limit: 1 };
			const pending = b.prefetch(page, one);
			void a.prefetch(page, one);
			await a.prefetch(tasks, 'started');
			a.invalidate([tags === 'shared' ? 'todos' : 'page1']);
			const latest = a.prefetch(page, two);
			await a.prefetch(tasks, 'again');
			old.resolve();
			await Promise.all([latest, pending]);
			expect(a.read(page, two).getSnapshot().value?.[0]?.title).toBe('current');
		},
	);

	async function savedPeers() {
		const persist = cache();
		const owner = createDataOwner({
			transport: async () => ({ ok: true, value: 'saved' }),
			persist: () => persist,
		});
		const first = connect(owner, persist);
		const peer = connect(owner, persist).store;
		await first.store.prefetch(tasks, 'one');
		await peer.prefetch(tasks, 'one');
		await waitForSaved(persist, tasks, 'one', 'saved');
		return { first, peer };
	}

	it.each(['retire', 'dispose'] as const)(
		'finishes %s when sending the last stale mark fails',
		async (action) => {
			const { first, peer } = await savedPeers();
			const failure = new Error('send failed');
			first.failSends(failure);
			first.store.invalidate(['other']);
			expect(() => first.store[action]()).toThrow(failure);
			expect(first.store.retired).toBe(true);
			expect(first.store.read(tasks, 'one').getSnapshot().value).toBeUndefined();
			if (action === 'retire') await vi.waitFor(() => expect(peer.retired).toBe(true));
			else {
				await peer.read(tasks, 'one').refresh();
				expect(peer.read(tasks, 'one').getSnapshot().value).toBe('saved');
			}
		},
	);

	it('can retry disposal to release the last reader after disconnect fails', async () => {
		const item = read({ name: 'item', output: text, cancel: true });
		const started = Promise.withResolvers<AbortSignal>();
		const release = Promise.withResolvers<void>();
		const owner = createDataOwner({
			transport: async (_, signal) => {
				started.resolve(signal);
				await release.promise;
				return { ok: true, value: 'done' };
			},
		});
		const tab = connect(owner, undefined, [item]);
		closers.push(tab.store.read(item).subscribe(() => {}));
		try {
			const signal = await started.promise;
			const failure = new Error('disconnect failed');
			tab.failSends(failure);
			expect(() => tab.store.dispose()).toThrow(failure);
			await tab.store.dispose();
			await vi.waitFor(() => expect(signal.aborted).toBe(true));
		} finally {
			release.resolve();
		}
	});

	it('reports both failed sends and still retries sign-out', async () => {
		const { first, peer } = await savedPeers();
		vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'], shouldClearNativeTimers: true });
		try {
			const errors = [new Error('save failed'), new Error('sign-out failed')];
			first.failSends(...errors);
			first.store.invalidate(['other']);
			expect(() => first.store.retire()).toThrow(expect.objectContaining({ errors }));
			expect(first.store.retired).toBe(true);
			await vi.advanceTimersByTimeAsync(30_000);
			await vi.waitFor(() => expect(peer.retired).toBe(true));
		} finally {
			first.failSends();
			vi.useRealTimers();
		}
	});

	it('keeps equal inputs with different tags separate when a change affects just one', async () => {
		const { calls, transport } = held();
		const owner = createDataOwner({ transport });
		const other = { ...tasks, tags: ['other'] };
		const first = connect(owner, undefined, [other]).store;
		const old = first.read(other, 'one');
		closers.push(old.subscribe(() => {}));
		await vi.waitFor(() => expect(old.getSnapshot().preview).toBe(true));
		const idle = connect(owner).store;
		await idle.publish(tasks, 'one', 'cached');
		const ready = observe(idle, 'ready');
		await vi.waitFor(() => expect(ready.getSnapshot().preview).toBe(true));
		idle.invalidate(['one']);
		const current = observe(connect(owner).store);
		await vi.waitFor(() => expect(current.getSnapshot().value).toBe('reading 3'));
		calls[0]!.finish('before');
		await vi.waitFor(() => expect(old.getSnapshot().value).toBe('before'));
		const barrier = observe(idle, 'delivered');
		await vi.waitFor(() => expect(barrier.getSnapshot().preview).toBe(true));
		expect(idle.read(tasks, 'one').getSnapshot().stale).toBe(true);
		calls[2]!.finish('after');
		await vi.waitFor(() => expect(current.getSnapshot().value).toBe('after'));
	});
});
