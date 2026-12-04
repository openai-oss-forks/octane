/**
 * A list read a page at a time, shown as one list.
 *
 * A view's page is an ordinary window of the view, `size` rows at
 * `offset = index * size`, so pages share records, and an edit moves a row
 * from one page to the next exactly as it moves rows within one window.
 *
 * A read's page is the read at the input its cursor derives from the page
 * before, so its pages are a chain: each confirmed page names the next.
 * Invariants of a chain:
 * - A page is added only after a confirmed page, never after a preview, and
 *   only at an input no page of the list has read.
 * - When a confirmed page names another next page than the one the list
 *   holds, as after a refresh, the pages that now follow load out of sight.
 *   The list shows what it last showed until they are all confirmed, then
 *   shows them together. If one fails, the list stays, and `loadMore` loads
 *   that page again.
 */
import type { Read, View } from './contracts.js';
import {
	entryKey,
	finished,
	internals,
	joinLoad,
	joinRefresh,
	waiter,
	type DataStore,
	type ReadHandle,
	type ReadSnapshot,
} from './store.js';

export interface PagesSnapshot<T> extends ReadSnapshot<T[]> {
	/** The next page is loading. Its preview, when it sends one, is already among the rows. */
	readonly loadingMore: boolean;
	/**
	 * Show the next page, when `more` says there is one. While a page has failed
	 * to load, wherever it is in the list, it loads that page again instead.
	 * While the next page is loading, it joins that load. Resolves once the page
	 * has loaded.
	 */
	readonly loadMore: () => Promise<void>;
}

export interface PagesHandle<T> {
	/**
	 * Stable between changes, so it can back `useSyncExternalStore`. Its `value`
	 * is the same array until a row changes, whatever else does.
	 */
	getSnapshot(): PagesSnapshot<T>;
	/** Observe every page loaded so far, and each one added later. */
	subscribe(notify: () => void): () => void;
	loadMore(): Promise<void>;
	refresh(): Promise<void>;
}

/** How a read that returns one page of a list continues. */
export interface PageCursor<I, O, T> {
	/** The rows one page holds, in order. */
	readonly rows: (page: O) => readonly T[];
	/**
	 * The input that reads the page after `page`, which `input` read: usually
	 * `input` with the cursor `page` returned. `null` or `undefined` when `page`
	 * is the last. An input the list has already read ends it too.
	 */
	readonly next: (page: O, input: I) => I | null | undefined;
}

/** How a list goes from one page to the next. */
interface Chain {
	readonly first: unknown;
	/** The input after a confirmed page, which `input` read and `count` pages end with; nullish at the end. */
	next(part: ReadSnapshot<any>, input: unknown, count: number): unknown;
	rows(value: any): readonly unknown[];
	/** Whether each page names the next, so a page that reloads can change every page after it. */
	readonly linked: boolean;
}

interface Page {
	readonly input: unknown;
	readonly key: string;
	readonly handle: ReadHandle<any>;
	/** The snapshot `next` was derived from. */
	part: ReadSnapshot<any> | null;
	/** The page this one's confirmed value names next, with its key; null at the end, and until confirmed. */
	next: { readonly input: unknown; readonly key: string } | null;
}

const lists = new WeakMap<DataStore, Map<string, PagesHandle<any>>>();

const confirmed = (part: ReadSnapshot<any>) => part.status === 'ready' && !part.preview;

/**
 * Read `view` `size` rows at a time (its default window when omitted), as one
 * list that grows with `loadMore()`. Equal arguments on one store return one
 * handle, so every component showing that list grows it together.
 */
export function pages<T>(
	store: DataStore,
	view: View<void, any, T>,
	params?: void,
	size?: number,
): PagesHandle<T>;
export function pages<P, T>(
	store: DataStore,
	view: View<P, any, T>,
	params: P,
	size?: number,
): PagesHandle<T>;
/**
 * Read a list whose server returns a page and a cursor for the next: `read`
 * at `input` is the first page, and `cursor.next` derives each later input.
 * One store has one such list for a read and its first input.
 */
export function pages<I, O, T>(
	store: DataStore,
	read: Read<I, O>,
	input: I,
	cursor: PageCursor<I, O, T>,
): PagesHandle<T>;
export function pages(
	store: DataStore,
	read: Read<any, any>,
	input: unknown,
	option?: number | PageCursor<any, any, any>,
): PagesHandle<any> {
	const cursor = typeof option === 'object' ? option : null;
	const size = cursor ? 0 : ((option as number | undefined) ?? (read as View<any, any>).view.limit);
	let byKey = lists.get(store);
	if (!byKey) lists.set(store, (byKey = new Map()));
	const key = `${entryKey(read.name, input)}\n${cursor ? 'cursor' : size}`;
	let list = byKey.get(key);
	if (!list) {
		const window = (index: number) => ({ ...(input as object), offset: index * size, limit: size });
		const chain: Chain = cursor
			? {
					first: input,
					next: (part, from) => cursor.next(part.value, from),
					rows: cursor.rows,
					linked: true,
				}
			: {
					first: window(0),
					next: (part, _, count) => (part.more ? window(count) : null),
					rows: (rows) => rows,
					linked: false,
				};
		byKey.set(key, (list = createPages(store, read, chain)));
	}
	return list;
}

function createPages(store: DataStore, read: Read<any, any>, chain: Chain): PagesHandle<any> {
	const inner = internals.get(store)!;
	const page = (input: unknown): Page => ({
		input,
		key: entryKey(read.name, input),
		handle: store.read(read, input),
		part: null,
		next: null,
	});
	/** The pages the list shows, the last of which may still be loading. */
	let shown = [page(chain.first)];
	/**
	 * The chain replacing `shown`, while it loads out of sight: `count` pages
	 * at most, each loaded again when `reload`. The snapshot is held meanwhile.
	 */
	let staged: {
		readonly pages: Page[];
		readonly count: number;
		readonly reload: boolean;
		/** Only a reader needs recovery from an obsolete failure, until a caller joins it. */
		automatic: boolean;
		links: Map<string, number> | null;
	} | null = null;
	/** The load of `staged` in flight; null after a failure or while recovery waits for a reader. */
	let following: Promise<void> | null = null;
	/** A retry can outlast its error or gain a saved value before the live reply. */
	let retry: { page: Page; done: Promise<void> | null } | null = null;
	let parts: ReadSnapshot<any>[] = [];
	let snapshot: PagesSnapshot<any> | null = null;
	let hiddenSnapshot: PagesSnapshot<any> | null = null;
	const listeners = new Set<() => void>();
	/** Each shown page's subscription, while anything observes the list. */
	let stops: Array<() => void> = [];
	const notify = () => {
		for (const listener of [...listeners]) listener();
	};
	// A listener of its own for each, so a page read at two places in a chain is observed twice.
	const watch = (added: Page) =>
		added.handle.subscribe(() => {
			// An earlier page listener can unsubscribe the list during this notification.
			if (!listeners.size) return;
			relink(added.key);
			notify();
		});

	/** The page after `pages[at]`, once that one is confirmed: null at the end. */
	function nextOf(
		pages: readonly Page[],
		at: number,
		part = pages[at]!.handle.getSnapshot(),
	): Page['next'] {
		const from = pages[at]!;
		if (part === from.part) return from.next;
		from.part = part;
		from.next = null;
		const input = confirmed(part) ? chain.next(part, from.input, at + 1) : null;
		if (input == null) return null;
		const key = entryKey(read.name, input);
		// An unchanged link already passed the check for repeated cursors.
		if (chain.linked && pages[at + 1]?.key !== key) {
			for (let seen = 0; seen <= at; seen++) if (pages[seen]!.key === key) return null;
		}
		return (from.next = { input, key });
	}

	function redirects(pages: Page[], at: number, current?: ReadSnapshot<any>): boolean {
		const part = current ?? pages[at]!.handle.getSnapshot();
		return confirmed(part) && nextOf(pages, at, part)?.key !== pages[at + 1]!.key;
	}

	/** The first page a confirmed cursor no longer names, or zero if all links still match. */
	function redirect(pages: Page[], current?: ReadSnapshot<any>[]): number {
		if (!chain.linked) return 0;
		for (let at = 0; at < pages.length - 1; at++)
			if (redirects(pages, at, current?.[at])) return at + 1;
		return 0;
	}

	function relink(
		changed?: string,
		start: 'watch' | 'loadMore' = 'watch',
	): Promise<void> | undefined {
		if (following) return;
		// A failed page only needs a retry while the chain still names it.
		const pages = staged?.pages ?? shown;
		if (changed !== undefined && staged?.links) {
			const at = staged.links.get(changed);
			if (at === undefined || !redirects(pages, at)) return;
		}
		const at = redirect(pages);
		if (!at && !staged?.automatic) return;
		return follow(at ? pages.slice(0, at) : pages, start);
	}

	/**
	 * Keep the displayed rows while the chain loads. A retry continues the
	 * failed chain, including its policy for reloading each subsequent page.
	 */
	function follow(pages: Page[], start: 'watch' | 'loadMore' | 'refresh' | 'retry'): Promise<void> {
		const previous = staged;
		const before = snapshot ?? getSnapshot();
		const retrying = start === 'retry';
		staged = {
			pages,
			count: shown.length,
			reload: retrying ? previous!.reload : start === 'refresh',
			automatic: start === 'watch' && previous !== null,
			links: null,
		};
		const current = staged;
		snapshot = {
			...before,
			refreshing: true,
			error: previous && (start === 'watch' || start === 'loadMore') ? undefined : before.error,
		};
		// Both the read and the list can notify a listener that joins this load.
		const done = waiter();
		following = done.promise;
		let first: Promise<void> | undefined;
		try {
			// A listener can supersede the refresh. A retry joins work the listener started.
			if (start === 'refresh') first = pages[0]!.handle.refresh();
			if (start !== 'watch') notify();
			if (retrying && !store.retired) {
				const last = pages[pages.length - 1]!;
				first = joinRefresh(inner.entries.get(last.key)?.inflight) ?? last.handle.refresh();
			}
		} catch (error) {
			done.reject(error);
			// A refresh already returned by the store still needs to settle the list.
			if (!first) {
				staged = previous;
				snapshot = before;
				following = null;
				return done.promise;
			}
		}
		load(first)
			.then((failed) => {
				if (following !== done.promise) return done.resolve();
				following = null;
				current.automatic = false;
				// Keep the displayed snapshot until we can follow any changed cursor in the same turn.
				if (!failed) {
					staged = null;
					relink();
				} else if (!listeners.size || !relink()) {
					// A watched page can move. Check its link without scanning the chain on every update.
					current.links = new Map();
					for (let at = 0; at + 1 < current.pages.length; at++)
						current.links.set(current.pages[at]!.key, at);
					snapshot = { ...snapshot!, refreshing: false, error: failed.error, more: true };
				}
				notify();
				done.resolve();
			})
			.catch((error) => {
				if (following === done.promise) following = null;
				done.reject(error);
			});
		return done.promise;
	}

	/** Load `staged` on from its last page. Return the page that failed, if any. */
	async function load(first?: Promise<void>): Promise<ReadSnapshot<any> | null> {
		const current = staged!;
		const { pages, count, reload } = current;
		if (first) await first;
		// Let the caller notify readers before starting recovery. They can join or leave.
		else if (current.automatic && listeners.size) await undefined;
		while (true) {
			const part = pages[pages.length - 1]!.handle.getSnapshot();
			if (!confirmed(part) || part.error !== undefined) return part;
			if (current.automatic && !stops.length) {
				// Keep the confirmed prefix. The next subscriber or caller rechecks its links.
				following = null;
				snapshot = { ...snapshot!, refreshing: false };
				return null;
			}
			const next = pages.length < count ? nextOf(pages, pages.length - 1, part) : null;
			if (!next) {
				if (retry && !pages.includes(retry.page)) retry = null;
				shown = pages;
				parts = [];
				// The first subscription installs watches before adding its listener.
				const old = stops;
				if (old.length) {
					// Keep shared pages observed unless a notification releases the old watches.
					const fresh = [];
					for (const item of pages) {
						if (!old.length) break;
						fresh.push(watch(item));
					}
					if (old.length) {
						stops = fresh;
						for (const stop of old) stop();
					} else for (const stop of fresh) stop();
				}
				return null;
			}
			const added = page(next.input);
			pages.push(added);
			await (reload ? added.handle.refresh() : inner.loading(added.handle, 'finished'));
		}
	}

	// An observed list already holds its loads. Pinning a cancellable one would
	// prevent it from stopping when the list is let go.
	const pin = () => !read.cancel || listeners.size === 0;
	const loading = (item: Page, hold = pin()): Promise<void> =>
		hold ? store.prefetch(read, item.input) : finished(inner.entries.get(item.key)?.inflight);

	function join(): Promise<void> {
		staged!.automatic = false;
		return following!;
	}

	function loadMore(): Promise<void> {
		if (following) return join();
		if (staged) return relink(undefined, 'loadMore') ?? follow(staged.pages, 'retry');
		if (retry) {
			const active = inner.entries.get(retry.page.key)?.inflight;
			const joined = joinLoad(active, pin(), retry.done);
			if (joined) return joined;
			retry = null;
		}
		for (const item of shown) {
			const part = item.handle.getSnapshot();
			if (part.error === undefined || confirmed(part)) continue;
			const active = inner.entries.get(item.key)?.inflight;
			// Refresh can notify a listener that calls loadMore again before it returns.
			retry = { page: item, done: null };
			const current = retry;
			current.done = joinLoad(active, pin()) ?? item.handle.refresh();
			return current.done;
		}
		const last = shown[shown.length - 1]!;
		const next = nextOf(shown, shown.length - 1);
		if (!next) {
			return shown.length > 1 && !confirmed(last.handle.getSnapshot())
				? loading(last)
				: Promise.resolve();
		}
		const added = page(next.input);
		shown.push(added);
		const hold = pin();
		if (listeners.size > 0) {
			// Subscribing can itself notify the last listener and let the list go.
			const observing = stops;
			const stop = watch(added);
			if (listeners.size && stops === observing) stops.push(stop);
			else stop();
		}
		const done = loading(added, hold);
		notify();
		return done;
	}

	function getSnapshot(): PagesSnapshot<any> {
		if (staged && snapshot) {
			const hidden = inner.hidden();
			if (hidden) return (hiddenSnapshot ??= { ...hidden, loadingMore: false, loadMore });
			return snapshot;
		}
		const current = shown.map((item) => item.handle.getSnapshot());
		if (
			snapshot &&
			current.length === parts.length &&
			current.every((part, index) => part === parts[index])
		)
			return snapshot;
		// Another page listener can read the list before our subscription starts the replacement.
		if (snapshot && listeners.size && redirect(shown, current)) return snapshot;
		parts = current;
		const first = current[0]!;
		const last = current[current.length - 1]!;
		let rows: unknown[] = [];
		let reloading = false;
		let ready = false;
		// A page that is not ready, such as an expired one reloading, leaves only
		// its own rows out: the pages after it are still current. Only the last
		// page shows a preview: one of an earlier page may not fit the pages after it.
		for (const part of current) {
			if (part.status === 'ready' && (part === last || !part.preview)) {
				rows.push(...chain.rows(part.value));
				ready = true;
			} else if (part !== last && part.status !== 'error') reloading = true;
		}
		// A created record joins every page of a chain that selects its entity; show it once,
		// after the rows loaded so far, until the server places it.
		if (chain.linked && current.length > 1) {
			const remaining = new Set(rows);
			if (remaining.size < rows.length) {
				// Keep the last strictly equal row. NaN is distinct from every row.
				rows = rows
					.reverse()
					.filter((row) => Number.isNaN(row) || remaining.delete(row))
					.reverse();
			}
		}
		// The same rows are the same array, so a reader of the rows alone sees no change.
		const before = snapshot?.value;
		if (before?.length === rows.length && rows.every((row, index) => row === before[index]))
			rows = before;
		const failed = current.find((part) => part.status === 'error');
		snapshot = {
			status: ready ? 'ready' : first.status === 'error' ? 'error' : 'pending',
			value: ready ? rows : undefined,
			error: failed ? failed.error : first.error,
			refreshing: reloading || current.some((part) => part.refreshing),
			stale: current.some((part) => part.stale),
			// A failed page, anywhere, is what `loadMore` does next.
			more: failed !== undefined || nextOf(shown, shown.length - 1, last) !== null,
			preview: last.preview,
			loadingMore: current.length > 1 && !confirmed(last) && last.status !== 'error',
			loadMore,
		};
		return snapshot;
	}

	return {
		getSnapshot,
		subscribe(listener) {
			if (listeners.size === 0) {
				stops = shown.map(watch);
				relink();
			}
			listeners.add(listener);
			return () => {
				listeners.delete(listener);
				if (listeners.size === 0) for (const stop of stops.splice(0)) stop();
			};
		},
		loadMore,
		refresh() {
			if (following) return join();
			// A chain is read again from its first page, since each page names the next;
			// with nothing confirmed to keep showing, that page loads as any read does.
			if (chain.linked && confirmed(shown[0]!.handle.getSnapshot()))
				return follow([shown[0]!], 'refresh');
			return Promise.all(shown.map((item) => item.handle.refresh())).then(() => {});
		},
	};
}
