/**
 * The data store: one owner for confirmed server values and pending writes.
 * It has no renderer and no compiler, so Octane, React and a plain test all
 * drive the same object.
 *
 * Invariants:
 * - A fetching subscriber, prefetch or refresh can start a shared load.
 *   A paused subscriber observes the same entry and can restore it from storage.
 * - A write is sent once. A transport failure after dispatch leaves the write
 *   uncertain, with its edit still shown, until `settle` names the outcome.
 * - Readers wait on the entry across attempts. A saved value can wake a first
 *   reader while a refresh still waits for the live result. Commit all snapshots
 *   before calling subscribers or cancelling displaced requests.
 * - Only a reply for the entry's current attempt, in a store that has not been
 *   retired, can change confirmed state.
 * - A preview belongs to the attempt that sent it. It shows only where the read
 *   has no confirmed value to show, the newest emitted replaces the one before,
 *   and the attempt's reply, failure or end removes it. It is never saved,
 *   seeded, or shared with another read.
 * - A cancellable load stops when its last fetching subscriber leaves, unless
 *   a `prefetch` or `refresh` joined that load. What it confirmed stays.
 * - Writes to a record its own create has not confirmed wait for that create.
 *   They are refused unsent if it is refused, and they carry the server's ID
 *   if the server assigned one.
 * - Every value one reply or commit carries is adopted before any reader is
 *   notified, so no render sees part of a server transaction.
 * - Every optimistic edit is an absolute patch, an insert by ID or a delete by
 *   ID. Applying one to a value that already includes it changes nothing, so an
 *   edit can be replayed over any newer value without counting twice.
 * - A view's records are shared: one table per entity holds the newest
 *   confirmed copy of each record any view has loaded, and every view of the
 *   entity is evaluated over that table with outstanding edits applied.
 * - A read only the server can order keeps the order and membership it was
 *   sent, but shares records with the views: its load gives them any newer
 *   copy, and it shows any copy newer than its own load.
 * - A change reaches the reads that can show it and no others: the reads whose
 *   confirmed value selects the record, the lists and views of its entity
 *   where it can add or move a row, and the read it replaces. What a change
 *   costs does not grow with the reads the store holds.
 * - A seed from a server render is adopted when its read is first asked for,
 *   so hydration finds the server's value without waiting or loading. It keeps
 *   its age: freshness and expiry count from when the server loaded it.
 */
import * as devalue from 'devalue';
import {
	DataError,
	allRows,
	parse,
	pendingTags,
	MAX_CHANGED_TAGS,
	type TagChanges,
	sameTags,
	type FeedFrame,
	type DataReply,
	type Entity,
	type EntitySelection,
	type DataRequest,
	type Feed,
	type Listener,
	type Read,
	type Tags,
	type Transport,
	type View,
	type ViewWindow,
	type Write,
	recordOf,
} from './contracts.js';
import {
	createFormHandle,
	IDLE,
	NO_FORM_SEED,
	rejectSubmission,
	type FormHandle,
	type FormSeed,
} from './form.js';
import {
	checkCacheKey,
	RECENT_EDITS,
	createPersistence,
	persistedRead,
	type Persistence,
	type PersistOptions,
	type Saving,
	type Stored,
} from './persist.js';
import { setHostTimeout, clearHostTimeout, hostDateNow, hostNow } from '../host-task.js';

export interface ReadSnapshot<T> {
	readonly status: 'pending' | 'ready' | 'error';
	/** The newest confirmed value with pending edits applied. */
	readonly value: T | undefined;
	readonly error: unknown;
	readonly refreshing: boolean;
	readonly stale: boolean;
	/**
	 * For a view, whether the list goes on past the rows shown, so a later
	 * window has rows. Always false for any other read.
	 */
	readonly more: boolean;
	/**
	 * Whether `value` is a provisional value its transport sent ahead of the
	 * reply, shown because the read has no confirmed one. The reply replaces it;
	 * a failed load removes it.
	 */
	readonly preview: boolean;
}

export interface ReadHandle<T> {
	/** Stable between changes, so it can back `useSyncExternalStore`. */
	getSnapshot(): ReadSnapshot<T>;
	/**
	 * Observe the read. With `fetch: false`, restore and observe cached data
	 * without requesting a live value. Other subscribers and explicit requests
	 * can still fetch. Resubscribe to change the option.
	 */
	subscribe(notify: () => void, options?: { readonly fetch?: boolean }): () => void;
	/** Reload and wait for any replacement, even without subscribers. Check the snapshot for errors. */
	refresh(): Promise<void>;
}

export interface ReadSnapshotOptions {
	readonly suspend: false;
	readonly fetch?: boolean;
}

const pausedSubscriptions = new WeakMap<ReadHandle<unknown>, ReadHandle<unknown>['subscribe']>();

/** Keep useSyncExternalStore subscribed across renders until the handle or fetch option changes. */
export function pausedSubscription(handle: ReadHandle<unknown>, options: ReadSnapshotOptions) {
	if (options.suspend !== false)
		throw new TypeError('octane/data: useRead with fetch: false requires suspend: false');
	let subscribe = pausedSubscriptions.get(handle);
	if (!subscribe) {
		subscribe = (notify) => handle.subscribe(notify, { fetch: false });
		pausedSubscriptions.set(handle, subscribe);
	}
	return subscribe;
}

/**
 * What a suspending reader of `handle` waits on: the load in flight, one
 * promise for every caller as `use` requires, or the account's confirmation
 * while the store is fenced.
 */
export function loading(store: DataStore, handle: ReadHandle<unknown>): Promise<void> {
	return internals.get(store)!.loading(handle, 'ready');
}

/** The write may have reached the server. Its edit stays visible until `settle`. */
export class DataUncertainError extends Error {
	readonly operationId: string;
	constructor(operationId: string, cause: unknown) {
		super('octane/data: the outcome of this write is unknown', { cause });
		this.name = 'DataUncertainError';
		this.operationId = operationId;
	}
}

/** The prerequisite create was refused, so this queued edit never reached the transport. */
class DependencyError extends DataError {
	constructor() {
		super('dependency');
	}
}

/** The store belonged to a grant that has ended, such as a signed-out account. */
export class DataRetiredError extends Error {
	constructor() {
		super('octane/data: this store has been retired');
		this.name = 'DataRetiredError';
	}
}

export interface DataStore {
	readonly retired: boolean;
	/** A read with no input; a view with no parameters shows its default window. */
	read<O>(read: Read<void, O>): ReadHandle<O>;
	read<R>(view: View<void, any, R>): ReadHandle<R[]>;
	read<I, O>(read: Read<I, O>, input: I): ReadHandle<O>;
	prefetch<I, O>(read: Read<I, O>, input: I): Promise<void>;
	write<I, O>(write: Write<I, O>, input: I): Promise<O>;
	/** A form for a write that declares `form` fields; `key` separates instances, such as rows. */
	form<I, O>(write: Write<I, O>, key?: string): FormHandle<I, O>;
	/** Mark matching reads stale. A fetching subscriber or pending refresh requests a reload. */
	invalidate(tags: readonly string[]): void;
	/**
	 * Name the outcome of an uncertain write, once a receipt lookup has
	 * established it. For a create whose server assigns IDs, pass the created
	 * record as `value`, or writes waiting on it are refused.
	 */
	settle(operationId: string, confirmed: boolean, value?: unknown): void;
	/**
	 * Take a confirmed value for a read from elsewhere, such as the app's own
	 * live subscription, as if a load had returned it: validated, shared with
	 * other reads of its records, saved, with pending edits still on top. It
	 * supersedes any load, restore or publish started before it. A view needs
	 * the window it was fetched for, so it cannot be published.
	 */
	publish<I, O>(read: Read<I, O>, input: I, value: unknown): Promise<void>;
	/**
	 * Erase one read's confirmed value, in memory and in persistent storage,
	 * and supersede any load or restore in flight. Observers see it pending; it
	 * loads again only when asked. Rejects when storage fails.
	 */
	forget<I, O>(read: Read<I, O>, input: I): Promise<void>;
	/**
	 * End this grant: clear every value and ignore late replies. Later writes,
	 * invalidations and settlements throw. Later reads stay pending without
	 * loading, so a render that still holds this store, such as a React island
	 * that has not yet received its replacement, shows nothing instead of failing.
	 * Memory is cleared at once; the returned promise settles once persistent
	 * storage is cleared, and every call returns the same one.
	 */
	retire(): Promise<void>;
	/** End this local store without erasing the account’s durable cache. */
	dispose(): Promise<void>;
	/**
	 * The confirmed values loaded so far, for a client store to start from.
	 * The text is safe inside `<script type="application/json">`. On a server,
	 * call it once the render is complete, then `retire()` the request's store.
	 */
	dehydrate(): string;
}

export interface DataStoreOptions {
	readonly transport: Transport;
	/** A server store's `dehydrate()` output. */
	readonly seed?: string | null | undefined;
	/** Elapsed milliseconds between writing the seed and opening this store, when known. */
	readonly seedAge?: number | undefined;
	/** On a server, the request's `forms(request).form`; `dehydrate()` carries it to the browser. */
	readonly form?: FormSeed | undefined;
	/**
	 * Save confirmed values to persistent storage, and start reads from them
	 * after a restart. Reads with `persist: false` are left out.
	 */
	readonly persist?: PersistOptions | undefined;
	/** Where feeds connect; `listen(store, feed)` needs one. */
	readonly listen?: Listener | undefined;
	/**
	 * Feeds the page listens to. A store with no `listen`, a server render's,
	 * asks each for its position before its first read, and its seed carries
	 * them, so the browser's feed resumes from before the page's values loaded.
	 */
	readonly feeds?: ReadonlyArray<Feed<void, any>> | undefined;
}

/**
 * @internal What `listen` and `receive` in feeds.ts need of a store. Only they
 * read it, so an app that uses no feed ships none of their code.
 */
export interface StoreInternals {
	readonly listen: Listener | undefined;
	/** Aborts when the store retires. */
	readonly retired: AbortSignal;
	/** Where feeds save their cursors, when the store persists. */
	readonly persisted: Persistence | null;
	/** Check changes received during asynchronous validation, including custom selections. */
	changedAt(entry: Entry, value: unknown, since: number): true | number | undefined;
	required(tags: readonly string[], since: number): true | number | undefined;
	resetOwner(): void;
	invalidateFromOwner(
		tags: readonly string[] | ReadonlyMap<string, number> | null,
		at: number,
		admission?: boolean,
	): void;
	/** Each feed's position when the server render that seeded this store began. */
	readonly seeded: ReadonlyMap<string, string>;
	/** Whether this read should apply a partial edit to its held value. */
	editable(entry: Entry): boolean;
	needsOwnRead(entry: Entry): boolean;
	discardSeed(key: string): void;
	readonly entries: ReadonlyMap<string, Entry>;
	/** Collect reads a partial feed edit can overtake. */
	reloadPending(name: string, reload: Set<Entry>, at?: number): void;
	/** Did a later owner change already call for a reload or supply its replacement? */
	later(entry: Entry, at?: number): 'reload' | 'replaced' | undefined;
	/** Apply the edit to the shared table and return the plain reads that also need it. */
	record(
		entity: Entity<any>,
		id: string,
		value: unknown,
		reload: Set<Entry>,
		at?: number,
	): readonly Entry[];
	/**
	 * Give a read a new confirmed value; `edited` keeps its load's age and sequence, for a value
	 * changed in part. Otherwise it loaded `age` milliseconds ago with owner order `requestedAt`, if known.
	 */
	rebase(
		entry: Entry,
		value: unknown,
		edited: boolean,
		reload: Set<Entry>,
		age?: number,
		requestedAt?: number,
		fromFeed?: boolean,
	): void;
	/**
	 * A read's confirmed value as its load returned it, and when it loaded; `null` while it
	 * has none, is stale or loading, or is a view, whose rows need their window's bounds.
	 */
	held(entry: Entry): { name: string; input: unknown; value: unknown; at: number } | null;
	/** Called after a server render's seed gives a read its value. */
	onSeed(notify: (entry: Entry) => void): void;
	/** The entry a reply for this wire key belongs to. */
	wireEntry(key: string, scope?: string): Entry | undefined;
	/** Show a write another tab sent, without sending it. */
	follow(operation: Operation): void;
	operation(id: string): Operation | undefined;
	operationFor(
		id: string,
		write: Write<any, any>,
		input: unknown,
		raw: unknown,
		status: Operation['status'],
	): Operation;
	/** Confirm a write another tab sent, with its reply and parsed output. */
	confirm(
		operation: Operation,
		reply: (DataReply & { ok: true }) | undefined,
		output: unknown,
		receivedAt: number,
	): void;
	/** Roll back a write another tab sent, which the server refused. */
	remove(operation: Operation): void;
	settleOperation(operation: Operation, confirmed: boolean, value: unknown): void;
	/** Settle each uncertain durable write by its receipt, as a restart does. */
	resettle(): void;
	/** Called after `settle` settles a write here, so other tabs can settle it too. */
	onSettle(notify: (id: string, confirmed: boolean, value: unknown) => void): void;
	/** Show every read as pending, or show them again. */
	fence(on: boolean): void;
	/** A suspended reader can use a saved value. A replacement page needs the live result. */
	loading(handle: ReadHandle<unknown>, wait: 'ready' | 'finished'): Promise<void>;
	/**
	 * Reload `reload`, then notify the readers of `changed` and of every read a changed record
	 * reached. A reply that predates this change to `names` is treated as overtaken.
	 */
	finish(
		reload: Set<Entry>,
		changed: readonly Entry[],
		names: ReadonlySet<string>,
		tags?: readonly string[],
		at?: number,
	): void;
}

/** @internal */
export const internals = new WeakMap<DataStore, StoreInternals>();

interface SeedEntry {
	readonly name: string;
	readonly input: unknown;
	readonly value: unknown;
	/** Milliseconds since the value loaded, measured when the seed was written. */
	readonly age: number;
	readonly stale?: boolean;
	readonly span?: Pick<Span, 'start' | 'first' | 'last'> | undefined;
}

/**
 * The part of a view's full order an entry holds: every record from `first` to
 * `last` in that order, where `first` sits at position `start`. A null `last`
 * means the window reaches the end of the list; `first` is null only at the top.
 */
interface Span {
	readonly start: number;
	readonly first: unknown;
	readonly last: unknown;
	/**
	 * Whether the span has already been reloaded once for rows or related records it lacks, so
	 * a list that shrank cannot loop.
	 */
	reloaded: boolean | 'scheduled';
	/** Whether the view's last evaluation found rows past its window, or the span goes on past its rows. */
	more: boolean;
	/**
	 * The view's index into the shared records: every confirmed record within
	 * the span, by ID. Evaluating the view reads these and the records pending
	 * edits touch, never the whole table.
	 */
	readonly rows: Map<string, unknown>;
	/**
	 * For a view with relations, the related records its load's rows pointed at, by `name\nid`,
	 * whether or not the server had them. A row that points at any other has changed since.
	 */
	readonly asked: ReadonlySet<string>;
}

/** Rows from one result share their order and the identity of the change.
 * Only the identity tells two windows they applied the same edit. */
interface RecordSource {
	readonly seq: number;
	at: number | undefined;
	readonly edit: string | number | undefined;
	readonly savedStale: boolean;
}

interface StoredRecord {
	readonly value: unknown;
	readonly source: RecordSource;
	/** A local edit cannot have made the record older than the copy it changed. */
	minimum: number | undefined;
}

/** A stale copy can predate an edit to an earlier read. Otherwise a fresh
 * restore keeps its owner order, even against a live request. */
function compareRecord(a: RecordSource, b: RecordSource) {
	if (a.savedStale !== b.savedStale) return a.savedStale ? -1 : 1;
	return a.at !== undefined && b.at !== undefined ? a.at - b.at : a.seq - b.seq;
}

function compareStored(record: StoredRecord, incoming: RecordSource) {
	if (record.minimum !== undefined && incoming.at !== undefined && incoming.at <= record.minimum)
		return 1;
	return compareRecord(record.source, incoming);
}

type Failure = { error: unknown };

interface BundledRead {
	readonly receivedAt: number;
	recheck: boolean;
}

interface DisplacedRead {
	entry: Entry;
	read: PendingRead;
	ready: ReturnType<typeof waiter> | null;
	finished: ReturnType<typeof waiter> | null;
}

/** A read outlives the attempts that supply it. Allocate only the promises callers use. */
interface PendingRead {
	/** Rows deleted while this attempt was running. A long wait can require a full recheck. */
	removed: Set<string> | true | undefined;
	work:
		| 'cache'
		| 'restore'
		| 'live'
		| 'concurrent'
		| 'failed'
		| 'expiry'
		| 'publish'
		| BundledRead
		| null;
	/** Keep this attempt running independently of an invalidated refresh. */
	pinned: boolean | 'starting';
	/** A pending refresh requests replacements even after the last subscriber leaves. */
	refresh: { waiter: ReturnType<typeof waiter>; replacement: boolean } | null;
	/** A nested commit must leave the decision to the outer callback that started it. */
	commits: number;
	/** The background commit that must report any error to its original callers. */
	notifying: DisplacedRead[] | null;
	ready: ReturnType<typeof waiter> | null;
	finished: ReturnType<typeof waiter> | null;
}

function validatingWrite(work: PendingRead['work'] | undefined): work is BundledRead {
	return work != null && typeof work === 'object';
}

/** @internal A newer value may displace a bundled write still being checked, but not a load. */
export function canReceiveValue(entry: Entry, at = Infinity): boolean {
	const work = entry.inflight?.work;
	return !work || (validatingWrite(work) && at >= work.receivedAt);
}

function waiter() {
	let resolve!: (next?: Promise<void>) => void;
	let reject!: (error: unknown) => void;
	const promise = new Promise<void>((done, fail) => {
		resolve = done;
		reject = fail;
	});
	return { promise, resolve, reject };
}

/** @internal Wait for the result even if storage supplies a value first. */
export function finished(read: PendingRead | null | undefined): Promise<void> {
	if (!read) return Promise.resolve();
	return (read.finished ??= waiter()).promise;
}

/** @internal A synchronous subscriber may already have forgotten the requested load. */
export function loadOwner(
	entry: Entry | undefined,
	done: Promise<void> | undefined,
): PendingRead | null {
	const read = entry?.inflight;
	return read && done && read.finished?.promise === done ? read : null;
}

/** @internal Join a load that can still answer. A saved fallback alone must not block a retry. */
export function joinLoad(read: PendingRead | null | undefined, pin: boolean): Promise<void> | null {
	if (!read?.work || read.work === 'failed' || read.work === 'cache') return null;
	if (pin) read.pinned = true;
	return finished(read);
}

/** @internal What can invalidate a pending request, including pages of the same view. */
export interface ReadScope {
	readonly tags: readonly string[];
	readonly dynamic: boolean;
}

/** @internal */
export interface Entry {
	readonly read: Read<any, any>;
	readonly input: unknown;
	readonly key: string;
	readonly subscribers: Set<() => void>;
	/** Subscribers that retain the entry and receive updates without requesting a load. */
	paused: number;
	readonly handle: ReadHandle<any>;
	/** The read's tags for this input. */
	readonly tags: readonly string[];
	/** Only replicas need to distinguish a shared change from an independent reload. */
	readonly owner:
		| {
				readonly scope: ReadScope;
				/** A peer may still be validating a view from before this removal. */
				removedAt: number;
				wireKey: string | undefined;
				/** A shared change remains due until adoption. True asks for an independent load. */
				reload: true | number | undefined;
				after: number | undefined;
				revision: string | undefined;
				edit: 'whole' | (number | string)[] | undefined;
		  }
		| undefined;
	base: unknown;
	hasBase: boolean;
	/** Entity names the confirmed value selects. */
	names: Set<string>;
	fetchedAt: number;
	/** Owner order of the read or feed event that supplied the whole value, if known. */
	requestedAt: number | undefined;
	/** Store sequence when the load that produced `base` started. */
	baseSeq: number;
	recordSource: RecordSource | undefined;
	error: unknown;
	stale: boolean;
	/** Whether an observer has seen `base`. A value loaded for a reader that had not mounted yet is not reloaded when it mounts. */
	served: boolean;
	/** Replies older than this change cannot supply the next value. */
	attempt: number;
	inflight: PendingRead | null;
	abort: AbortController | null;
	keepTimer: unknown | undefined;
	expireTimer: unknown | undefined;
	/** The newest provisional value of the load in flight. */
	preview: { readonly value: unknown } | null;
	snapshot: ReadSnapshot<any> | null;
	/** A view entry's span; null for a read and for a view with no value. */
	span: Span | null;
	/** A promise identifies the current restore, including when a live reader joins it. */
	storage: 'unchecked' | 'checked' | Promise<void>;
	/** The last projection of a read's value, so an unchanged one keeps its identity. */
	projected: { base: unknown; parts: Map<unknown, unknown>; value: unknown } | null;
	/** For a view with relations, the keys of `joining` it is listed under. */
	related: readonly string[];
}

/** @internal */
export interface Operation {
	readonly id: string;
	readonly write: Write<any, any>;
	/** The validated input the optimistic edit uses. */
	input: unknown;
	/** What the caller passed, which is what the server validates. */
	raw: unknown;
	entityId: string;
	draft: unknown;
	/** A create's hold on later writes to its record; settles when the create does. */
	gate: { promise: Promise<void>; resolve(): void; reject(error: unknown): void } | null;
	status: 'pending' | 'uncertain' | 'confirmed';
	/** Store sequence when the write was confirmed; values loaded later include it. */
	settledSeq: number;
}

const PENDING: ReadSnapshot<any> = {
	status: 'pending',
	value: undefined,
	error: undefined,
	refreshing: false,
	stale: false,
	more: false,
	preview: false,
};

/** What a retired store's reads wait on: nothing will arrive. */
const NEVER = new Promise<void>(() => {});
const RETIRED_HANDLE: ReadHandle<any> = {
	getSnapshot: () => PENDING,
	subscribe: () => () => {},
	refresh: () => NEVER,
};

const RETIRED_FORM: FormHandle<any, never> = {
	getSnapshot: () => IDLE,
	subscribe: () => () => {},
	hidden: () => [],
	submit: (source) => rejectSubmission(source, new DataRetiredError()),
};

/** A server-side cap also applies; this bounds what one write asks for. */
const MAX_REFRESH = 8;

/** Rows a view loads either side of what it shows, so small moves need no reload. */
const MARGIN = 20;

const EMPTY: readonly unknown[] = [];
const NO_VIEWS: ReadonlySet<never> = new Set();
const NO_KEYS: ReadonlySet<string> = new Set();

const isView = (read: Read<any, any>): read is View<any, any> => 'view' in read;

/** The window a view entry shows, from its input. */
function shown(entry: Entry): { offset: number; limit: number } {
	const window = (entry.input ?? {}) as ViewWindow;
	return {
		offset: window.offset ?? 0,
		limit: window.limit ?? (entry.read as View<any, any>).view.limit,
	};
}

/** A contract's tags for one input. */
function tagsFor(tags: Tags<any>, input: unknown): readonly string[] {
	return typeof tags === 'function' ? tags(input) : tags;
}

/**
 * What a load asks the server for. A view asks for its window plus a margin
 * either side, and one row more, which says whether the list ends inside it.
 */
function wireInput(entry: Entry): unknown {
	if (!isView(entry.read)) return entry.input;
	const { offset, limit } = shown(entry);
	// The margins give way to the view's cap; the window itself never does, so the server refuses it.
	const start = Math.max(0, offset - Math.min(MARGIN, Math.max(0, entry.read.view.max - limit)));
	const asked = offset - start + limit;
	const count = Math.max(asked, Math.min(entry.read.view.max, asked + MARGIN + 1));
	return { ...(entry.input as object), offset: start, limit: count };
}

/** @internal Pages with different displayed ranges can request the same window. */
export function entryWireKey(entry: Entry): string {
	if (!isView(entry.read)) return entry.key;
	if (entry.owner?.wireKey) return entry.owner.wireKey;
	const key = entryKey(entry.read.name, wireInput(entry));
	if (entry.owner) entry.owner.wireKey = key;
	return key;
}

/** Whether two rows show the same fields, so an unchanged view keeps its array. */
function sameRow(a: unknown, b: unknown): boolean {
	if (a === b) return true;
	if (a === null || b === null || typeof a !== 'object' || typeof b !== 'object') return false;
	const keys = Object.keys(a);
	if (keys.length !== Object.keys(b).length) return false;
	return keys.every((key) => Object.is((a as any)[key], (b as any)[key]));
}

/** Compare confirmed read outputs only when a bundled refresh and a newer full value raced. */
function sameWireValue(a: unknown, b: unknown): boolean {
	if (Object.is(a, b)) return true;
	try {
		return devalue.stringify(a) === devalue.stringify(b);
	} catch {
		// A custom transport can return objects the wire codec cannot represent.
		return false;
	}
}

/** Canonicalize object field order while retaining the types and references used on the wire. */
const keyEncoding: NonNullable<Parameters<typeof devalue.stringify>[2]> = {
	operations: {
		shapeOf(value) {
			const shape = devalue.defaultStringifyOperations.shapeOf(value);
			if (shape.kind === 'plain' || shape.kind === 'null-proto') shape.keys.sort();
			return shape;
		},
	},
};

/** `value` with its entity ID changed from `from` to `to`, copied; other values unchanged. */
function renameId(entity: Entity<any>, value: unknown, from: string, to: string): unknown {
	return value !== null && typeof value === 'object' && (value as any)[entity.key] === from
		? { ...value, [entity.key]: to }
		: value;
}

/** @internal Reads and feed cursors use the same key format. A new cursor cannot cover old cached reads. */
export function entryKey(name: string, input: unknown): string {
	const encoded =
		input === undefined ? 'undefined' : devalue.stringify(input, undefined, keyEncoding);
	return `${name}\nwire:${encoded}`;
}

/**
 * A key for `input` that is cheap to make and, like `entryKey`, equal only for
 * equal inputs: for a missing input, a primitive, or a plain object of
 * primitives, with its keys sorted as `entryKey` sorts them. `null` for anything else, which only
 * `entryKey` encodes. -0 and non-finite numbers are left out, since they
 * print as other values.
 */
function lookupKey(input: unknown): string | null {
	if (input === undefined) return '';
	if (input === null || typeof input !== 'object') return lookupValue(input);
	// `entryKey` encodes a null-prototype object apart from a plain one; it alone handles them.
	if (Object.getPrototypeOf(input) !== Object.prototype) return null;
	const keys = Object.keys(input).sort();
	let key = '{';
	for (const name of keys) {
		const value = lookupValue((input as Record<string, unknown>)[name]);
		if (value === null) return null;
		key += `${JSON.stringify(name)}:${value},`;
	}
	return key;
}

function lookupValue(value: unknown): string | null {
	if (typeof value === 'string') return JSON.stringify(value);
	if (typeof value === 'boolean' || value === null) return String(value);
	if (typeof value === 'number' && Number.isFinite(value) && !Object.is(value, -0))
		return String(value);
	return null;
}

/** @internal Keep the SSR seed format readable across client and server releases. Server feeds take no parameters. */
export function seedCursorKey(feedName: string): string {
	return feedName + '\nundefined';
}

/** @internal Copy-on-write replacement of the arrays and objects named in `replace`. */
export function rewrite(value: unknown, replace: Map<unknown, unknown>): unknown {
	if (replace.has(value)) return replace.get(value);
	if (value === null || typeof value !== 'object') return value;
	const array = Array.isArray(value);
	const prototype = Object.getPrototypeOf(value);
	if (!array && prototype !== Object.prototype && prototype !== null) return value;
	let copy: any;
	for (const key of Object.keys(value)) {
		const item = (value as any)[key];
		const next = rewrite(item, replace);
		if (next !== item) (copy ??= array ? (value as unknown[]).slice() : { ...value })[key] = next;
	}
	return copy ?? value;
}

/** @internal The same scope identifies a request, its broadcast and a peer offer. */
export function scopeKey(scope: ReadScope | undefined) {
	return JSON.stringify(scope);
}

/**
 * @internal Owner order at read dispatch, or at both dispatch and receipt for a bundled write.
 */
export interface RequestOrder {
	readonly at?: number;
	/** Wall time when the owner started a shared read. */
	readonly loadedAt?: number;
	readonly started?: number;
	readonly removed?: { at: number; keys: Set<string> | true };
}
/** @internal */
export const requestTimes = new WeakMap<
	DataReply,
	RequestOrder & { writeChanges?: TagChanges; release?: () => void }
>();
/** @internal Owner order and any shared tag invalidation for a feed frame. */
export const sharedFrames = new WeakMap<
	FeedFrame,
	{ tags: readonly string[] | undefined; at: number }
>();

/**
 * @internal Replies, previews and feed frames whose values the shared owner
 * validated with this build's schemas, so the store adopts them as they came.
 */
export const validatedReplies = new WeakSet<object>();
/** Whether the shared owner validated `value`, a reply, preview or feed frame. */
export const ownerValidated = (value: unknown): boolean =>
	typeof value === 'object' && value !== null && validatedReplies.has(value);

/** How a store saves: its own persistence, or one a replica forwards to its owner. */
export type PersistenceFactory = (
	collect: (key: string) => Saving | null | undefined,
	inUse: (key: string) => boolean,
) => Persistence;

/** Whether two values of one read select the same records in the same places. */
function sameRecords(before: EntitySelection[], after: EntitySelection[]): boolean {
	return (
		before.length === after.length &&
		before.every(({ entity, source }, at) => {
			const next = after[at]!.source;
			if (after[at]!.entity !== entity || Array.isArray(source) !== Array.isArray(next))
				return false;
			if (!Array.isArray(source)) return entity.id(source) === entity.id(next);
			return (
				source.length === next.length &&
				source.every(
					(item, index) => item === next[index] || entity.id(item) === entity.id(next[index]),
				)
			);
		})
	);
}

/** @internal */
export function selections(read: Read<any, any>, value: unknown): EntitySelection[] {
	const selected = read.entities ? read.entities(value) : [];
	return Array.isArray(selected) ? selected : [selected];
}

/** @internal Bound the IDs retained by a request that never answers. */
export function rememberRemoval(removed: Set<string> | true | undefined, name: string, id: string) {
	if (removed === true || (removed && removed.size >= 256)) return true;
	return (removed ?? new Set<string>()).add(`${name}\n${id}`);
}

/** @internal */
export function needsRecheck(
	entry: Entry,
	value: unknown,
	removed: Set<string> | true | undefined,
) {
	if (!removed || removed === true || value === undefined || !isView(entry.read)) return true;
	// Only a deletion from the list itself can shift a later window from outside it.
	if ((wireInput(entry) as ViewWindow).offset) {
		const primary = `${entry.read.view.of.name}\n`;
		for (const key of removed) if (key.startsWith(primary)) return true;
	}
	for (const { entity, source } of selections(entry.read, value))
		for (const row of Array.isArray(source) ? source : [source])
			if (removed.has(`${entity.name}\n${entity.id(row)}`)) return true;
	return false;
}

export function createDataStore(options: DataStoreOptions): DataStore {
	return createStore(options);
}

/** @internal A replica forwards persistence and reload intent to its owner. */
export function createStore(
	options: DataStoreOptions,
	replica?: {
		TagChanges: typeof TagChanges;
		persist: PersistenceFactory;
		reopen(entry: Entry): void;
		invalidate(tags: readonly string[] | ReadonlySet<string> | null, at?: number): void;
		forget(key: string): void;
		evict(entry: Entry): void;
		position(): number | undefined;
		transport(
			request: DataRequest,
			signal: AbortSignal,
			preview?: (value: unknown) => void,
			entry?: Entry,
		): Promise<DataReply>;
	},
): DataStore {
	if (options.persist) checkCacheKey(options.persist.key);
	const transport = replica?.transport ?? options.transport;
	const entries = new Map<string, Entry>();
	const seeds = new Map<string, SeedEntry>();
	let staleSeedTags: Map<string, boolean> | undefined;
	let seedsStale = false;
	/** Created records' operation IDs, by entity, mapped to the IDs their servers assigned. */
	const assigned = new Map<string, string>();
	const parsed = options.seed
		? (devalue.parse(options.seed) as {
				reads: SeedEntry[];
				form: FormSeed;
				cursors?: Array<[string, string]>;
			})
		: null;
	const seedAge = options.seedAge ?? 0;
	if (!Number.isFinite(seedAge) || seedAge < 0) throw new RangeError('Invalid seed age');
	const seedTime = parsed ? hostNow() : 0;
	for (const seed of parsed?.reads ?? []) seeds.set(entryKey(seed.name, seed.input), seed);
	const formSeed = options.form ?? parsed?.form ?? NO_FORM_SEED;
	/** A refused submission's outcome goes to the first form that matches it, once. */
	let formOutcome = formSeed;
	const forms = new Map<string, FormHandle<any, any>>();
	const queues = new Map<string, Promise<unknown>>();
	/** Confirmed records that views have loaded, by entity name and then ID. */
	const records = new Map<string, Map<string, StoredRecord>>();
	/** The entries holding a view's span, by entity name. */
	const views = new Map<string, Set<Entry>>();
	/**
	 * The reads, other than views, that show an entity's records: by `name\nid`, those whose
	 * confirmed value selects that record, and by `name`, those that select a list of the entity,
	 * which a created record joins.
	 */
	const selecting = new Map<string, Entry | Set<Entry>>();
	/**
	 * The views that show a record through a relation, by the related record's `name\nid`: those
	 * holding a row that points at it, shown or in the margin, whether or not the store holds
	 * that record.
	 */
	const joining = new Map<string, Entry | Set<Entry>>();
	// A local edit can change or remove a relation. The response still
	// establishes which related rows an older result cannot put back.
	const requested = new Map<string, Entry | Set<Entry>>();
	/** Each joined row's own record, so a row made of the same objects is shown again as it is. */
	const joinedFrom = new WeakMap<object, unknown>();
	const inflight = new Set<Entry>();
	/** Abort listeners can call back into the store. Run them after the whole change is visible. */
	let cancelled: AbortController[] | undefined;
	/** Reads a change to a shared record or an edit has reached, until `commitReached` commits them. */
	const reached = new Set<Entry>();
	/** Local change sequence for writes and last edit in owner order for shared reads. */
	const touched = new Map<string, { seq: number; edit: number }>();
	function lastChange(name: string) {
		let change = touched.get(name);
		if (!change) touched.set(name, (change = { seq: 0, edit: 0 }));
		return change;
	}
	let operations: Operation[] = [];
	let sequence = 0;
	let retired = false;
	/** Reads show nothing until the account is confirmed, as a retired store's do. */
	let fenced: { readonly lifted: Promise<void>; lift(): void } | null = null;
	const retiring = new AbortController();
	/** A replica's way to tell other tabs a write was settled here. */
	let settled: ((id: string, confirmed: boolean, value: unknown) => void) | null = null;
	/** The feeds' positions a server render took before its first read, for its seed. */
	const cursors: Array<[string, string]> = [];
	const positions =
		options.feeds?.length && !options.listen && !options.seed
			? Promise.all(
					options.feeds.map((feed) =>
						Promise.resolve()
							.then(() => {
								// Position probes bypass request(), which waits on these probes itself.
								assertLive();
								return transport(
									{ kind: 'position', name: feed.name, input: undefined },
									// A retired render, cancelled or failed, stops asking.
									retiring.signal,
								);
							})
							.then(
								(reply) => {
									if (reply.ok && typeof reply.value === 'string') {
										cursors.push([seedCursorKey(feed.name), reply.value]);
									}
								},
								// Without a position the browser's feed starts from its connection.
								() => {},
							),
					),
				)
			: null;
	let retirement: Promise<void> | null = null;
	let disposal: Promise<void> | null = null;
	const inUse = (key: string) => !!entries.get(key)?.subscribers.size;
	const persisted = !options.persist
		? null
		: replica
			? replica.persist(saving, inUse)
			: createPersistence(options.persist, saving, inUse);
	const durable = new Set(options.persist?.journal?.writes);
	// All pending validations consult the same marks. A custom selector may
	// identify the changed entity only after the result arrives.
	let changes: TagChanges | undefined;
	function changedAt(entry: Entry, value: unknown, since: number, marks = changes) {
		if (!marks || marks.latest <= since) return;
		// A replacement can drop the very record that made the held value stale.
		const known = outstanding(entry, since, marks);
		if (known || !entry.owner!.scope.dynamic) return known;
		return marks.required(
			selections(entry.read, value).map(({ entity }) => entity.name),
			since,
		);
	}
	function outstanding(entry: Entry, since: number, marks = changes) {
		if (!marks || marks.latest <= since) return;
		const pending = entry.owner!.reload;
		if (typeof pending === 'number' && pending > since) return pending;
		const tags = marks.required(entry.owner!.scope.tags, since);
		const names = marks.required(entry.names, since);
		return tags === true || names === true || Math.max(tags ?? 0, names ?? 0) || undefined;
	}
	// A delayed partial edit can still improve an old, stale snapshot. It cannot
	// replace a newer one or cancel the request already fetching that replacement.
	function later(entry: Entry, at?: number) {
		if (at === undefined || !outstanding(entry, at)) return;
		if (!entry.hasBase || outstanding(entry, entry.requestedAt ?? entry.owner?.after ?? 0))
			return 'reload' as const;
		// The feed marks saved copies of this entity stale. Save the current one again.
		persisted?.mark(entry.key);
		return 'replaced' as const;
	}
	function replaced(entry: Entry, after: number | undefined) {
		if (!entry.owner) return;
		entry.owner.after = after;
		entry.owner.edit = 'whole';
	}
	function editedAt(entry: Entry, edit?: number | string) {
		const owner = entry.owner;
		if (!persisted || !owner || owner.edit === 'whole') return;
		// One event can touch several rows. Keep its position once. Zero
		// ends the shared part of a batch at the first independent edit.
		const edits = owner.edit ?? [];
		const last = edits[edits.length - 1];
		if (last === 0 || (edit && last === edit)) return;
		edits.push(edits.length < RECENT_EDITS ? (edit ?? 0) : 0);
		owner.edit = edits;
	}
	if (options.persist?.journal) void recover(options.persist.journal);

	// Include static entity names even for an empty result. A different build
	// can use the same wire key but invalidate that value under different tags.
	function matchesEntry(entry: Entry, tags: ReadonlySet<string> | ReadonlyMap<string, number>) {
		for (const tag of entry.owner?.scope.tags ?? entry.tags) if (tags.has(tag)) return true;
		for (const name of entry.names) if (tags.has(name)) return true;
		return false;
	}
	function savedTags(entry: Entry, names = entry.names): string[] {
		return [...(entry.owner?.scope.tags ?? entry.tags), ...names];
	}

	/** What persistent storage keeps for an entry: its confirmed value, never a pending edit. */
	function saving(key: string): Saving | null | undefined {
		const entry = entries.get(key);
		// A direct read replacement may have no invalidation tags. After eviction its older
		// copy has to be deleted before a cursor can advance past the missing replacement.
		if (!entry) return null;
		if (!entry.read.persist) return undefined;
		if (!entry.hasBase) return null;
		const { span } = entry;
		// Replicas of the same owner read start from the same content. Advance
		// the revision when collecting a real edit so another queued edit can
		// name its predecessor even while disk is still saving the first one.
		const owner = entry.owner;
		const edit = owner?.edit;
		let previous: string | undefined;
		if (owner) {
			if (edit !== 'whole')
				previous =
					owner.revision ?? (entry.requestedAt === undefined ? '' : String(entry.requestedAt));
			owner.revision = edit === undefined && previous ? previous : crypto.randomUUID();
			owner.edit = undefined;
		}
		const stored: Stored = {
			value: span ? confirmedRows(entry) : entry.base,
			savedAt: entry.fetchedAt,
			stale: entry.stale,
			span: span && { start: span.start, first: span.first, last: span.last },
			tags: savedTags(entry),
		};
		return {
			stored,
			read: persistedRead(entry.read),
			requestedAt: entry.requestedAt,
			dynamic: entry.owner?.scope.dynamic,
			after: owner?.after,
			revision: owner?.revision,
			previous,
			edit: edit === 'whole' ? undefined : edit,
		};
	}

	/** Save an entry once its confirmed value changes; a view's change is every view's of its entity. */
	function save(entry: Entry): void {
		if (!persisted) return;
		if (!isView(entry.read)) persisted.mark(entry.key);
		else for (const view of viewEntries(entry.read.view.of.name)) persisted.mark(view.key);
	}

	/** The confirmed records within a view's span, in its order, each with its confirmed related records. */
	function confirmedRows(entry: Entry): unknown[] {
		const { compare, joins } = (entry.read as View<any, any>).view;
		const rows = [...entry.span!.rows.values()].sort(compare);
		if (joins.length === 0) return rows;
		const confirmed = (entity: Entity<any>, id: string) => records.get(entity.name)?.get(id)?.value;
		return rows.map((row) => joinRow(joins, row, confirmed));
	}

	/**
	 * A view's row as it is shown: the record with, under each relation's name, the record
	 * `find` gives for its key. A related record that shows what `was` shows is taken from
	 * `was`, so a row whose parts are unchanged has the fields of the row before it.
	 */
	function joinRow(
		joins: View<any, any>['view']['joins'],
		row: any,
		find: (entity: Entity<any>, id: string) => unknown,
		was?: any,
	): unknown {
		const joined = { ...row };
		for (const [name, entity, key] of joins) {
			const related = row[key] == null ? undefined : find(entity, String(row[key]));
			joined[name] = was !== undefined && sameRow(was[name], related) ? was[name] : related;
		}
		return joined;
	}

	/** A record as `entry` shows it: the shared copy with every outstanding edit applied. */
	function latest(entry: Entry, entity: Entity<any>, id: string): unknown {
		let value = records.get(entity.name)?.get(id)?.value;
		for (const operation of operations) {
			const { effect } = operation.write;
			if (effect?.entity.name !== entity.name || operation.entityId !== id) continue;
			if (!shows(operation, entry)) continue;
			if (effect.kind === 'remove') value = undefined;
			else if (effect.kind === 'create') value ??= operation.draft;
			else if (value !== undefined) value = { ...value, ...(operation.input as object) };
		}
		return value;
	}

	function assertLive(): void {
		if (retired) throw new DataRetiredError();
	}

	function shows(operation: Operation, entry: Entry): boolean {
		if (operation.status !== 'confirmed') return true;
		if (entry.baseSeq >= operation.settledSeq) return false;
		if (!entry.span) return true;
		// A view reads the shared record, which may postdate the view's own load.
		const record = records.get(operation.write.effect!.entity.name)?.get(operation.entityId);
		if (!record) return operation.write.effect!.kind !== 'remove';
		return record.source.seq < operation.settledSeq;
	}

	function viewEntries(name: string): ReadonlySet<Entry> {
		return views.get(name) ?? NO_VIEWS;
	}

	/** Whether `value` counts toward the rows above a view's span. */
	function above(entry: Entry, value: unknown): boolean {
		const { where, compare } = (entry.read as View<any, any>).view;
		const { first } = entry.span!;
		return first !== null && where(value, entry.input) && compare(value, first) < 0;
	}

	function inSpan(entry: Entry, value: unknown): boolean {
		const { where, compare } = (entry.read as View<any, any>).view;
		const { start, first, last } = entry.span!;
		// A window past the end has no lower bound to establish which rows it covers.
		if (start > 0 && first === null) return false;
		return (
			where(value, entry.input) &&
			(first === null || compare(first, value) <= 0) &&
			(last === null || compare(value, last) <= 0)
		);
	}

	/**
	 * Store a confirmed record unless a newer copy is held. A view whose span
	 * starts below the top knows its position only by count; a change that moves
	 * a record across that edge shifts every row, so the view reloads, unless its
	 * own load is newer than the change and so already counts it. A record with
	 * no earlier copy is new only when this store's own create made it; one that
	 * another load brought was already where the server put it.
	 */
	function putRecord(
		entity: Entity<any>,
		value: unknown,
		origin: RecordSource,
		source: Entry | null,
		reload: Set<Entry>,
		created = false,
	): boolean {
		const { seq, at, edit } = origin;
		let table = records.get(entity.name);
		if (!table) records.set(entity.name, (table = new Map()));
		const id = entity.id(value);
		const old = table.get(id);
		if (old && compareStored(old, origin) > 0) return false;
		const checkOmission = !old && at !== undefined;
		if (checkOmission) {
			for (const view of viewEntries(entity.name)) {
				if (!newerView(view, source, origin) || !inSpan(view, value)) continue;
				// The old row no longer belongs here. It could still belong in
				// the source if it moved outside this filter or page.
				const { first, last } = view.span!;
				if (
					source &&
					((view.read as View<any, any>).view.where !== allRows || first !== null || last !== null)
				)
					reload.add(source);
				return false;
			}
			if (requested.size)
				for (const view of selectors(`${entity.name}\n${id}`, requested))
					if (newerView(view, source, origin)) return false;
		}
		const minimum =
			at === undefined && old && !old.source.savedStale
				? (old.source.at ?? old.minimum)
				: undefined;
		table.set(id, { value, source: origin, minimum });
		reach(entity.name, id, reload, source, edit);
		const moved = old !== undefined || created;
		for (const entry of viewEntries(entity.name)) {
			const { rows, start } = entry.span!;
			// A newer view checked above already placed this row outside its span.
			const included = !(checkOmission && newerView(entry, source, origin)) && inSpan(entry, value);
			const changed = included || rows.delete(id);
			if (included) rows.set(id, value);
			if (!source) persisted?.mark(entry.key);
			if (entry === source) continue;
			if (changed) editedAt(entry, edit);
			const shifted =
				moved &&
				start > 0 &&
				seq >= entry.baseSeq &&
				(old !== undefined && above(entry, old.value)) !== above(entry, value);
			if (changed || shifted) reconcile(entry, source, edit, reload, shifted);
		}
		return true;
	}

	// A shared replacement will place the rows and joins again, even for
	// an idle view. Another read can update its old span without cancelling
	// that replacement. A later independent edit can overtake the request.
	function reconcile(
		entry: Entry,
		source: Entry | null,
		edit: string | number | undefined,
		reload: Set<Entry>,
		uncertain: boolean,
	) {
		const change = entry.owner?.reload;
		if (typeof change === 'number') {
			if (source?.recordSource?.at !== undefined || (typeof edit === 'number' && edit < change))
				return;
			// This replacement will also refill a short page.
			if (entry.span) entry.span.reloaded = true;
		} else if (!uncertain) return;
		reload.add(entry);
	}

	function newerView(view: Entry, source: Entry | null, origin: RecordSource) {
		return view !== source && compareRecord(view.recordSource!, origin) > 0;
	}

	/** A page can omit a row in its span or explicitly lack a related row.
	 * As with a returned record, keep a newer copy and save the merged view. */
	function omitRecord(
		name: string,
		id: string,
		old: StoredRecord,
		source: Entry,
		reload: Set<Entry>,
	): boolean {
		const origin = source.recordSource!;
		if (compareStored(old, origin) >= 0) return false;
		dropRecord(name, id, source, reload, origin.edit);
		return true;
	}

	/** Delete a record from the shared table and from every view's index. */
	function dropRecord(
		name: string,
		id: string,
		source: Entry | null,
		reload: Set<Entry>,
		edit?: string | number,
	): void {
		records.get(name)!.delete(id);
		reach(name, id, reload, source, edit);
		for (const entry of viewEntries(name)) {
			const changed = entry.span!.rows.delete(id);
			if (entry !== source && changed) {
				editedAt(entry, edit);
				reconcile(entry, source, edit, reload, source !== null);
			}
			if (!source) persisted?.mark(entry.key);
		}
	}

	/**
	 * Have the next commit reach every read that can show a record: its holders, its entity's
	 * views, and the views with a row that points at it.
	 */
	function reach(
		name: string,
		id: string,
		reload?: Set<Entry>,
		source: Entry | null = null,
		edit?: string | number,
	): void {
		const key = `${name}\n${id}`;
		for (const entry of selectors(key)) reached.add(entry);
		for (const entry of selectors(key, joining)) {
			reached.add(entry);
			if (!reload) continue;
			if (entry !== source) {
				editedAt(entry, edit);
				reconcile(entry, source, edit, reload, false);
			}
			persisted?.mark(entry.key);
		}
		for (const entry of viewEntries(name)) reached.add(entry);
	}

	/** Reach the reads an edit can show in. An edit to a record not yet confirmed shows in its entity's lists. */
	function reachEdit(operation: Operation): void {
		const { effect } = operation.write;
		if (!effect) return;
		const { name } = effect.entity;
		reach(name, operation.entityId);
		const drafted =
			effect.kind === 'create' ||
			operations.some(
				({ write, entityId }) =>
					write.effect?.kind === 'create' &&
					write.effect.entity.name === name &&
					entityId === operation.entityId,
			);
		if (drafted) for (const entry of selectors(name)) reached.add(entry);
	}

	/** The reads listed under `key`. Most records have one, so a set is made only for a second. */
	function selectors(key: string, index = selecting): Iterable<Entry> {
		const held = index.get(key);
		return held === undefined ? NO_VIEWS : held instanceof Set ? held : [held];
	}

	/** The keys of `selecting` a read whose value selects `selected` is listed under. */
	function selectionKeys(selected: EntitySelection[]): string[] {
		const keys: string[] = [];
		for (const { entity, source } of selected) {
			if (Array.isArray(source)) keys.push(entity.name);
			for (const item of Array.isArray(source) ? source : [source])
				keys.push(`${entity.name}\n${entity.id(item)}`);
		}
		return keys;
	}

	/** Move `entry` in `index` from the keys it was listed under to those it is now. */
	function relist(
		entry: Entry,
		before: Iterable<string>,
		after: Iterable<string>,
		index = selecting,
	): void {
		for (const key of before) {
			const held = index.get(key);
			if (held === entry) index.delete(key);
			else if (held instanceof Set && held.delete(entry) && held.size === 0) index.delete(key);
		}
		for (const key of after) {
			const held = index.get(key);
			if (held === undefined) index.set(key, entry);
			else if (held instanceof Set) held.add(entry);
			else if (held !== entry) index.set(key, new Set([held, entry]));
		}
	}

	/** List a view in `joining` under the related records the rows it holds point at, and no others. */
	function point(entry: Entry, related: readonly string[]): void {
		relist(entry, entry.related, related, joining);
		entry.related = related;
	}

	/** An entry's attempt, where a change `finish` applied to an entity it selects counts as one. */
	function attemptOf(entry: Entry): number {
		let { attempt } = entry;
		if (touched.size > 0)
			for (const name of entry.names) attempt = Math.max(attempt, touched.get(name)?.seq ?? 0);
		return attempt;
	}

	function pending(entry: Entry): PendingRead {
		if (entry.inflight) return entry.inflight;
		clearHostTimeout(entry.keepTimer);
		entry.keepTimer = undefined;
		inflight.add(entry);
		return (entry.inflight = {
			removed: undefined,
			work: null,
			pinned: false,
			refresh: null,
			commits: 0,
			notifying: null,
			ready: null,
			finished: null,
		});
	}

	function displace(entry: Entry, read: PendingRead): void {
		if (!read.notifying) return;
		read.notifying.push({ entry, read, ready: read.ready, finished: read.finished });
		read.notifying = null;
		read.ready = read.finished = null;
	}

	function release(entry: Entry, failure?: Failure): void {
		const read = entry.inflight;
		if (!read) return;
		entry.inflight = null;
		inflight.delete(entry);
		displace(entry, read);
		if (failure) {
			read.ready?.reject(failure.error);
			read.finished?.reject(failure.error);
		} else {
			read.ready?.resolve();
			read.finished?.resolve();
		}
	}

	/** Delete a record a confirmed write removed; views that counted it above their span reload. */
	function deleteRecord(
		entity: Entity<any>,
		id: string,
		reload: Set<Entry>,
		edit?: string | number,
	): void {
		const old = records.get(entity.name)?.get(id);
		if (!old) return;
		dropRecord(entity.name, id, null, reload, edit);
		for (const entry of viewEntries(entity.name))
			if (entry.span!.start > 0 && above(entry, old.value))
				reconcile(entry, null, edit, reload, true);
	}

	/** Drop records no remaining view's span holds. */
	function collectRecords(name: string): void {
		const table = records.get(name);
		if (!table) return;
		const held = viewEntries(name);
		// A record another entity's view is joined to stays while that view holds the row pointing at it.
		const joined = new Set<string>();
		for (const entries of views.values())
			for (const entry of entries)
				for (const [, entity, key] of (entry.read as View<any, any>).view.joins)
					if (entity.name === name)
						for (const row of entry.span!.rows.values() as Iterable<any>)
							if (row[key] != null) joined.add(String(row[key]));
		for (const id of table.keys()) {
			// And while a row an edit has pointed at it is held, which only `joining` knows.
			let kept = joined.has(id) || joining.has(`${name}\n${id}`);
			for (const entry of held) if (kept || (kept = entry.span!.rows.has(id))) break;
			if (!kept) table.delete(id);
		}
	}

	/**
	 * A view's rows: the shared records with every outstanding edit applied,
	 * filtered by its rule, in its order, within its span. When edits leave the
	 * span too few rows to fill the window, the view shows what it has and
	 * reloads once.
	 */
	function evaluate(entry: Entry): unknown[] {
		const span = entry.span!;
		const { of, compare, joins } = (entry.read as View<any, any>).view;
		const { offset, limit } = shown(entry);
		// A window past the end of the list holds no records to bound it.
		if (span.start > 0 && span.first === null) {
			span.more = false;
			point(entry, EMPTY as string[]);
			return EMPTY as unknown[];
		}
		const table = records.get(of.name);
		const merged = new Map(span.rows);
		// An edit can move a record into the span from anywhere in the table.
		for (const { write, entityId } of operations) {
			if (write.effect?.entity.name !== of.name || merged.has(entityId)) continue;
			const record = table?.get(entityId);
			if (record) merged.set(entityId, record.value);
		}
		const edited = new Set<string>();
		let unsettled = false;
		for (const operation of operations) {
			const { effect } = operation.write;
			if (effect?.entity.name !== of.name || !shows(operation, entry)) continue;
			if (operation.status !== 'confirmed') unsettled = true;
			const id = operation.entityId;
			const current = merged.get(id);
			if (effect.kind === 'patch') {
				if (current === undefined) continue;
				merged.set(id, { ...(current as object), ...(operation.input as object) });
			} else if (effect.kind === 'remove') {
				merged.delete(id);
			} else if (current === undefined) {
				merged.set(id, operation.draft);
			}
			edited.add(id);
		}
		// An edit that moves a record across the top of the span moves every row in it.
		let shift = 0;
		if (span.start > 0) {
			for (const id of edited) {
				const confirmed = table?.get(id)?.value;
				const value = merged.get(id);
				if (value !== undefined && above(entry, value)) shift++;
				if (confirmed !== undefined && above(entry, confirmed)) shift--;
			}
		}
		const rows: unknown[] = [];
		for (const value of merged.values()) if (inSpan(entry, value)) rows.push(value);
		rows.sort(compare);
		if (joins.length > 0) {
			// Every row the view holds counts, shown or not: a change to a record one points at
			// reaches the view, and a record that arrives for one is kept for when its row shows.
			const related: string[] = [];
			for (const row of rows as any[])
				for (const [, entity, key] of joins)
					if (row[key] != null) related.push(`${entity.name}\n${row[key]}`);
			const listed = entry.related;
			if (related.length !== listed.length || related.some((key, at) => key !== listed[at]))
				point(entry, related);
		}
		const from = offset - span.start - shift;
		const short = from < 0 || (span.last !== null && rows.length < from + limit);
		span.more = rows.length > from + limit || span.last !== null;
		let next = rows.slice(Math.max(0, from), Math.max(0, from + limit));
		const previous = entry.snapshot?.value as unknown[] | undefined;
		let unasked = false;
		if (joins.length > 0) {
			const find = (entity: Entity<any>, id: string) => latest(entry, entity, id);
			/** The rows shown before, by ID, for a row that has moved. */
			let before: Map<string, unknown> | undefined;
			next = next.map((row: any, index) => {
				const id = of.id(row);
				let was = previous?.[index] as any;
				if (was !== undefined && of.id(was) !== id)
					was = (before ??= new Map(previous!.map((shown) => [of.id(shown), shown]))).get(id);
				// The usual case: the record and its related records are the objects they were.
				if (was !== undefined && joinedFrom.get(was) === row) {
					let same = true;
					for (const [name, entity, key] of joins)
						same &&= was[name] === (row[key] == null ? undefined : find(entity, String(row[key])));
					if (same) return was;
				}
				const made = joinRow(joins, row, find, was);
				const joined = sameRow(was, made) ? was : made;
				joinedFrom.set(joined, row);
				return joined;
			});
			// A row an edit or an event pointed at a record the load never brought, or said it lacked.
			for (const row of next as any[])
				for (const [name, entity, key] of joins)
					unasked ||=
						row[name] === undefined &&
						row[key] != null &&
						!span.asked.has(`${entity.name}\n${row[key]}`);
		}
		// A reload cannot fill the window, or bring a record an edit points at, until the server
		// has the edits; each one that settles evaluates the view again.
		// A bundled answer already supplies the replacement window once validation finishes.
		if (
			(short || unasked) &&
			!unsettled &&
			!span.reloaded &&
			!validatingWrite(entry.inflight?.work)
		) {
			span.reloaded = 'scheduled';
			// Not inside the render that asked for the snapshot.
			queueMicrotask(() => {
				if (!retired && entry.span === span && entries.get(entry.key) === entry) {
					span.reloaded = true;
					if (typeof entry.owner?.reload !== 'number') invalidateEntry(entry);
					touch(entry);
				}
			});
		}
		if (
			previous !== undefined &&
			previous.length === next.length &&
			previous.every((row, index) => sameRow(row, next[index]))
		)
			return previous;
		return next;
	}

	/** The confirmed value with every outstanding edit applied, in submission order. */
	function project(entry: Entry, confirmedOnly = false): unknown {
		if (!entry.read.entities || (operations.length === 0 && records.size === 0)) return entry.base;
		const replace = new Map<unknown, unknown>();
		for (const { entity, source } of selections(entry.read, entry.base)) {
			const list = Array.isArray(source);
			let items: unknown[] = list ? source : [source];
			// A copy of a record newer than this read's load, from a view or another read.
			const table = records.get(entity.name);
			if (table) {
				for (let index = 0; index < items.length; index++) {
					const record = table.get(entity.id(items[index]));
					if (
						record &&
						compareStored(record, entry.recordSource!) > 0 &&
						!sameRow(record.value, items[index])
					) {
						if (items === source) items = items.slice();
						items[index] = record.value;
					}
				}
			}
			for (const operation of operations) {
				if (confirmedOnly && operation.status !== 'confirmed') continue;
				const { effect } = operation.write;
				if (effect?.entity.name !== entity.name || !shows(operation, entry)) continue;
				const index = items.findIndex((item) => entity.id(item) === operation.entityId);
				if (effect.kind === 'patch') {
					if (index < 0) continue;
					items = items.slice();
					items[index] = { ...(items[index] as object), ...(operation.input as object) };
				} else if (effect.kind === 'remove') {
					// A single selected item stays until the reload: the read's output has
					// no shape for "absent", so removing it could not satisfy its schema.
					if (index >= 0 && list) items = items.filter((_, at) => at !== index);
				} else if (index < 0 && list) {
					items = [...items, operation.draft];
				}
			}
			if (list ? items !== source : items[0] !== source)
				replace.set(source, list ? items : items[0]);
		}
		if (replace.size === 0) return entry.base;
		if (confirmedOnly) return rewrite(entry.base, replace);
		// Unchanged parts keep the last value, so a reader is not told of a change that is not one.
		const last = entry.projected;
		if (last !== null && last.base === entry.base && last.parts.size === replace.size) {
			const { parts } = last;
			let same = true;
			for (const [source, part] of replace) {
				const previous = parts.get(source);
				same &&=
					sameRow(previous, part) ||
					(Array.isArray(previous) &&
						Array.isArray(part) &&
						previous.length === part.length &&
						previous.every((item, index) => sameRow(item, part[index])));
			}
			if (same) return last.value;
		}
		const value = rewrite(entry.base, replace);
		entry.projected = { base: entry.base, parts: replace, value };
		return value;
	}

	function isStale(entry: Entry): boolean {
		return entry.stale || hostDateNow() - entry.fetchedAt >= entry.read.fresh;
	}

	function buildSnapshot(entry: Entry): ReadSnapshot<any> {
		const usable = entry.hasBase && hostDateNow() - entry.fetchedAt < entry.read.expire;
		// A confirmed value is never replaced by a provisional one.
		const preview = !usable && entry.preview !== null;
		const work = entry.inflight?.work;
		return {
			status: usable || preview ? 'ready' : entry.error === undefined || work ? 'pending' : 'error',
			value: usable
				? entry.span
					? evaluate(entry)
					: project(entry)
				: preview
					? entry.preview!.value
					: undefined,
			error: entry.error,
			// Validating a bundled write can continue a visible refresh, but does not start one.
			refreshing: usable && (validatingWrite(work) ? !!entry.snapshot?.refreshing : !!work),
			stale: usable && isStale(entry),
			// After `value`, whose evaluation sets it.
			more: usable && entry.span !== null && entry.span.more,
			preview,
		};
	}

	/**
	 * Recompute snapshots, then notify the readers of those that changed. Every
	 * snapshot is current before any reader runs, so a reader of one view never
	 * sees another mid-change.
	 */
	function commit(
		changed: readonly Entry[] | ReadonlySet<Entry>,
		background = false,
		failure?: Failure,
	): void {
		const notify: Entry[] = [];
		const displaced: DisplacedRead[] | null = background ? [] : null;
		for (const entry of changed) {
			const read = entry.inflight;
			if (read && read.commits++ === 0) read.notifying = displaced;
			const previous = entry.snapshot;
			let next: ReadSnapshot<any>;
			try {
				next = buildSnapshot(entry);
			} catch (error) {
				failure ??= { error };
				continue;
			}
			if (
				previous !== null &&
				previous.status === next.status &&
				previous.value === next.value &&
				previous.error === next.error &&
				previous.refreshing === next.refreshing &&
				previous.stale === next.stale &&
				previous.more === next.more &&
				previous.preview === next.preview
			) {
				continue;
			}
			entry.snapshot = next;
			notify.push(entry);
		}
		const aborts = cancelled;
		cancelled = undefined;
		try {
			if (aborts) for (const abort of aborts) abort.abort();
			for (const entry of notify) {
				if (entry.subscribers.size === 0) continue;
				for (const reader of [...entry.subscribers]) reader();
			}
		} catch (error) {
			failure ??= { error };
		}
		let reported = false;
		// A callback can replace or forget the read, then throw. Only the original
		// callers receive that error. On success they follow any replacement.
		if (displaced) {
			for (const { entry, read, ready, finished } of displaced) {
				if (failure) {
					if (ready || finished) reported = true;
					ready?.reject(failure.error);
					finished?.reject(failure.error);
					// A new prefetch can keep this attempt alive, but only a new refresh
					// can request replacements after the original caller has left.
					if (entry.inflight === read && read.refresh && read.refresh.waiter !== read.finished)
						dropRefresh(entry, read);
				} else if (entry.inflight !== read) {
					ready?.resolve();
					finished?.resolve();
				} else {
					if (read.ready) ready?.resolve(read.ready.promise);
					else read.ready = ready;
					if (read.finished) finished?.resolve(read.finished.promise);
					else read.finished = finished;
				}
			}
		}
		// A callback or the view evaluation above can request more work for this read.
		for (const entry of changed) {
			const read = entry.inflight;
			if (!read || !read.commits) continue;
			read.commits--;
			if (read.commits) continue;
			const issue = background && !read.notifying ? undefined : failure;
			read.notifying = null;
			if (!read.work && entry.span?.reloaded !== 'scheduled') {
				if (issue && (read.ready || read.finished)) reported = true;
				release(entry, issue);
				idle(entry);
			} else if (read.work === 'failed' && read.finished) {
				// Report the live failure now. A suspended reader can still use a saved fallback.
				if (issue) {
					reported = true;
					read.finished.reject(issue.error);
				} else read.finished.resolve();
				read.finished = null;
				read.refresh = null;
			} else if (read.ready && entry.snapshot?.status === 'ready' && !entry.snapshot.preview) {
				read.ready.resolve();
				read.ready = null;
			}
		}
		// A background producer has no caller of its own. Report a commit exception once.
		if (failure && !(background && reported)) throw failure.error;
	}

	function touch(entry: Entry): void {
		commit([entry]);
	}

	/**
	 * Commit `changed` with every read a changed record or edit has reached. A load that starts
	 * while a component renders commits its own read alone: the reads a seed adopted in that
	 * render reached wait for the next change that settles, as the render's own state does.
	 */
	function commitReached(
		changed: Iterable<Entry> = EMPTY as Entry[],
		background = false,
		failure?: Failure,
	): void {
		const all = new Set(changed);
		for (const entry of reached) all.add(entry);
		reached.clear();
		commit(all, background, failure);
	}

	/** Commit the reads `operation`'s edit shows in, after it was added, removed or settled. */
	function touchEdit(operation: Operation): void {
		reachEdit(operation);
		commitReached();
	}

	function reloadAll(reload: Set<Entry>): void {
		for (const entry of reload) {
			if (entries.get(entry.key) !== entry) continue;
			invalidateEntry(entry);
			reached.add(entry);
		}
	}

	/** Drop the confirmed value, so every later reader loads a new one. */
	function forget(entry: Entry): void {
		clearHostTimeout(entry.expireTimer);
		if (entry.hasBase && !isView(entry.read))
			relist(entry, selectionKeys(selections(entry.read, entry.base)), EMPTY as string[]);
		point(entry, EMPTY as string[]);
		entry.base = undefined;
		entry.hasBase = false;
		entry.names = new Set();
		entry.snapshot = null;
		if (entry.span) {
			views.get((entry.read as View<any, any>).view.of.name)!.delete(entry);
			if (entry.owner && entry.span.asked.size) relist(entry, entry.span.asked, NO_KEYS, requested);
		}
		entry.span = null;
	}

	/** Start the retention clock for an entry nothing observes. */
	function idle(entry: Entry): void {
		// A load in flight is demand: retention starts when it lands.
		if (entry.subscribers.size > 0 || entry.inflight || entry.keepTimer !== undefined) return;
		// A timer that long would fire at once: a value kept that long is kept for the session.
		if (entry.read.keep >= 2 ** 31) return;
		entry.keepTimer = setHostTimeout(() => {
			entry.keepTimer = undefined;
			// A handle outlives its entry; an evicted one must not show what it once held.
			const view = isView(entry.read) ? entry.read.view : undefined;
			// A busy page can run this before the host task that collects a marked value.
			persisted?.release(entry.key);
			// Once evicted there is no local entry to remember the change. Only
			// a request that is still running at the owner can predate it.
			replica?.evict(entry);
			forget(entry);
			entries.delete(entry.key);
			const lookup = lookupKey(entry.input);
			if (lookup !== null && lookups.get(entry.read)?.get(lookup) === entry)
				lookups.get(entry.read)!.delete(lookup);
			if (view !== undefined) {
				collectRecords(view.of.name);
				for (const [, entity] of view.joins) collectRecords(entity.name);
			}
			collect();
		}, entry.read.keep);
	}

	/** Drop confirmed edits that every remaining value already includes. */
	function collect(): void {
		operations = operations.filter((operation) => {
			if (operation.status !== 'confirmed') return true;
			const { effect } = operation.write;
			if (!effect) return false;
			const name = effect.entity.name;
			for (const entry of entries.values()) {
				if (entry.hasBase && entry.names.has(name) && shows(operation, entry)) return true;
			}
			return false;
		});
	}

	/** A seed or restored value needs its selected names before it can
	 * establish any shared rows, including rows missing from its window. */
	function initialSelection(entry: Entry, value: unknown) {
		const selected = selections(entry.read, value);
		return { selected, names: new Set(selected.map(({ entity }) => entity.name)) };
	}

	/** `reload` collects views that a change to shared records left unable to place their rows. */
	function adopt(
		entry: Entry,
		value: unknown,
		startedSeq: number,
		age = 0,
		reload?: Set<Entry>,
		options?: {
			bounds?: SeedEntry['span'];
			initial?: ReturnType<typeof initialSelection>;
			preserveOrder?: boolean;
			partial?: boolean;
			at?: number | undefined;
			edit?: string;
			savedStale?: boolean;
		},
	): void {
		const selected = options?.initial?.selected ?? selections(entry.read, value);
		let merged = false;
		if (entry.read.entities && !options?.partial) {
			entry.recordSource = {
				seq: startedSeq,
				at: options?.at,
				edit: options?.edit ?? options?.at,
				savedStale: !!options?.savedStale,
			};
		}
		if (!isView(entry.read)) {
			// An edit or a reload usually selects the records the last value did.
			const before = entry.hasBase ? selections(entry.read, entry.base) : [];
			if (!sameRecords(before, selected))
				relist(entry, selectionKeys(before), selectionKeys(selected));
		}
		if (isView(entry.read)) {
			const { of, joins } = entry.read.view;
			const later = reload ?? new Set();
			let rows = value as any[];
			let asked = NO_KEYS;
			if (joins.length > 0) {
				// Related records join their own entities' shared records; a row keeps its own.
				const keys = new Set<string>();
				for (const row of rows)
					for (const [name, entity, key] of joins) {
						if (row[key] != null) {
							const id = String(row[key]);
							const ref = `${entity.name}\n${id}`;
							if (entry.owner && row[name] === undefined && !keys.has(ref)) {
								const old = records.get(entity.name)?.get(id);
								if (old && !omitRecord(entity.name, id, old, entry, later)) merged = true;
							}
							keys.add(ref);
						}
						if (
							row[name] !== undefined &&
							!putRecord(entity, row[name], entry.recordSource!, entry, later)
						)
							merged = true;
					}
				asked = keys;
				rows = rows.map((row) => recordOf(row, joins));
			}
			const { offset, limit } = wireInput(entry) as { offset: number; limit: number };
			if (entry.owner && joins.length)
				relist(entry, entry.span?.asked ?? NO_KEYS, asked, requested);
			entry.span = {
				...(options?.bounds ?? {
					start: offset,
					first: offset > 0 ? (rows[0] ?? null) : null,
					last: rows.length < limit ? null : rows[rows.length - 1],
				}),
				reloaded: false,
				more: false,
				rows: new Map(),
				asked,
			};
			const loaded = new Set<string>();
			for (const row of rows) {
				loaded.add(of.id(row));
				if (!putRecord(of, row, entry.recordSource!, entry, later)) merged = true;
			}
			// An older copy inside this span that the server left out has changed since.
			for (const [id, record] of records.get(of.name) ?? []) {
				if (!inSpan(entry, record.value)) continue;
				if (!loaded.has(id)) {
					if (omitRecord(of.name, id, record, entry, later)) continue;
					merged = true;
				}
				entry.span.rows.set(id, record.value);
			}
			let held = views.get(of.name);
			if (!held) views.set(of.name, (held = new Set()));
			held.add(entry);
			if (!reload) reloadAll(later);
		} else if (entry.read.entities && !options?.partial) {
			// A partial edit already updated the shared table once in record().
			// Records the server ordered: views get a newer copy of a record they hold, and
			// nothing else moves. A record no view holds stays out: the views' own loads say
			// which records they show, and this one may be older than theirs.
			const later = reload ?? new Set();
			for (const { entity, source } of selected) {
				const table = records.get(entity.name);
				if (table === undefined) continue;
				let shared = false;
				for (const item of Array.isArray(source) ? source : [source]) {
					if (!table.has(entity.id(item))) continue;
					putRecord(entity, item, entry.recordSource!, entry, later);
					shared = true;
				}
				if (shared) for (const view of viewEntries(entity.name)) persisted?.mark(view.key);
			}
			if (!reload) reloadAll(later);
		}
		entry.base = value;
		entry.hasBase = true;
		entry.names = options?.initial?.names ?? new Set(selected.map(({ entity }) => entity.name));
		entry.fetchedAt = hostDateNow() - age;
		if (!options?.preserveOrder) {
			entry.requestedAt = undefined;
			if (entry.owner) {
				entry.owner.reload = undefined;
				entry.owner.after = replica?.position();
				entry.owner.revision = undefined;
				entry.owner.edit = undefined;
			}
		}
		// A combined window differs from the owner's original reply.
		if (merged && entry.owner) {
			editedAt(entry);
			persisted?.mark(entry.key);
		}
		entry.baseSeq = startedSeq;
		entry.stale = false;
		entry.served = entry.subscribers.size > 0;
		entry.error = undefined;
		clearHostTimeout(entry.expireTimer);
		if (entry.read.expire < 2 ** 31) scheduleExpiry(entry, entry.read.expire - age);
		collect();
	}

	function scheduleExpiry(entry: Entry, delay: number): void {
		entry.expireTimer = setHostTimeout(() => {
			replica?.evict(entry);
			forget(entry);
			if (entry.inflight?.work === 'expiry') entry.inflight.work = null;
			if (hasDemand(entry)) load(entry);
			touch(entry);
		}, delay);
	}

	// A local change can reach an evicted read as well as a seed not yet shown.
	function invalidateInactive(tags: readonly string[] | ReadonlySet<string>, at?: number) {
		replica?.invalidate(tags, at);
		invalidateSeeds(tags);
	}
	function invalidateSeeds(tags: Iterable<string>, local = true): void {
		if (seeds.size === 0 || seedsStale) return;
		staleSeedTags ??= new Map();
		for (const tag of tags) {
			staleSeedTags.set(tag, local || staleSeedTags.get(tag) === true);
			if (staleSeedTags.size > MAX_CHANGED_TAGS) {
				seedsStale = true;
				staleSeedTags = undefined;
				return;
			}
		}
	}

	function discardSeed(key: string): void {
		if (seeds.delete(key) && seeds.size === 0) staleSeedTags = undefined;
	}

	let seededHere: ((entry: Entry) => void) | undefined;

	/**
	 * Start an entry from the server's value. Hydration is synchronous, so a
	 * validator that answers asynchronously, or rejects, leaves an ordinary load.
	 */
	function adoptSeed(entry: Entry): void {
		const seed = seeds.get(entry.key);
		if (!seed) return;
		const invalidated = staleSeedTags;
		discardSeed(entry.key);
		const age = seed.age + seedAge + Math.max(0, hostNow() - seedTime);
		if (!Number.isFinite(age) || age < 0 || age >= entry.read.expire) return;
		let value: unknown;
		let bounds: SeedEntry['span'];
		try {
			value = parse(entry.read.output, seed.value);
			if (value instanceof Promise) {
				void value.catch(() => {});
				return;
			}
			if (seed.span !== undefined && isView(entry.read)) {
				const { start, first, last } = seed.span;
				const { offset } = wireInput(entry) as { offset: number };
				if (start !== offset || (start === 0 && first !== null)) return;
				const { of, compare } = entry.read.view;
				// Seed adoption is synchronous. Async bounds use the ordinary validated load.
				const lower = first === null ? null : parse(of.schema, first);
				if (lower instanceof Promise) {
					void lower.catch(() => {});
					return;
				}
				const upper = last === null ? null : parse(of.schema, last);
				if (upper instanceof Promise) {
					void upper.catch(() => {});
					return;
				}
				if (start > 0 && lower === null && (upper !== null || (value as unknown[]).length > 0))
					return;
				if (lower !== null && upper !== null && compare(lower, upper) > 0) return;
				bounds = { start, first: lower, last: upper };
			}
		} catch {
			return;
		}
		const reload = new Set<Entry>();
		// Decide staleness before the seed can change another window's rows.
		const initial = initialSelection(entry, value);
		const tags = invalidated || changes ? savedTags(entry, initial.names) : [];
		const shared = changes?.required(tags, 0);
		let independent = seed.stale === true || seedsStale || entry.owner?.reload === true;
		let stale = independent || !!shared;
		if (invalidated)
			for (const tag of tags) {
				if (!invalidated.has(tag)) continue;
				stale = true;
				if (invalidated.get(tag)) independent = true;
			}
		adopt(entry, value, 0, age, reload, {
			bounds,
			initial,
			at: entry.owner ? 0 : undefined,
			savedStale: !!entry.owner && stale,
		});
		entry.stale = stale;
		if (entry.owner) {
			if (!entry.owner.edit) replaced(entry, 0);
			else entry.owner.after = 0;
			entry.owner.reload = independent || shared;
		}
		save(entry);
		seededHere?.(entry);
		// A seed is adopted while a render asks for its read.
		if (reload.size > 0)
			queueMicrotask(() => {
				if (retired) return;
				reloadAll(reload);
				commitReached();
			});
	}

	/**
	 * Call the transport after the caller's synchronous work. A component that
	 * reads unloaded data starts its load while rendering; the transport, and any
	 * state it updates, must not run inside that render. A transport that throws
	 * synchronously still reports through the promise.
	 */
	async function request(
		payload: DataRequest,
		signal: AbortSignal,
		preview?: (value: unknown) => void,
		entry?: Entry,
	): Promise<DataReply> {
		await undefined;
		// Read after the feeds' positions, so no change falls between them and a value.
		if (positions) await positions;
		assertLive();
		if (replica) return replica.transport(payload, signal, preview, entry);
		if (payload.kind === 'read' && signal.aborted) throw signal.reason;
		return transport(payload, signal, preview);
	}

	function hasDemand(entry: Entry): boolean {
		return entry.subscribers.size > entry.paused;
	}

	/**
	 * Start an entry from persistent storage, as from a seed. A fresh value
	 * needs no load; a stale one shows while its load runs.
	 */
	function restoreValue(entry: Entry): Promise<void> {
		const current = () =>
			!retired && entries.get(entry.key) === entry && entry.storage === disk && !entry.hasBase;
		const started = replica?.position() ?? 0;
		const disk = persisted!.restore(entry.key, persistedRead(entry.read)).then(async (stored) => {
			if (!stored || !current()) return;
			const age = Math.max(0, hostDateNow() - stored.savedAt);
			let value: unknown;
			try {
				if (age >= entry.read.expire) throw new Error('expired');
				value = ownerValidated(stored)
					? stored.value
					: await parse(entry.read.output, stored.value);
			} catch {
				if (current()) persisted!.discard(entry.key, stored.revision);
				return;
			}
			if (!current()) return;
			const reload = new Set<Entry>();
			const error = entry.error;
			const initial = initialSelection(entry, value);
			const tags = entry.owner ? savedTags(entry, initial.names) : undefined;
			const stale =
				entry.stale ||
				!!(
					tags &&
					(!sameTags(tags, stored.tags) ||
						changes?.required(tags, Math.max(started, stored.after ?? 0)))
				);
			adopt(entry, value, 0, age, reload, {
				initial,
				preserveOrder: true,
				// A prior session predates every live owner read. Apply the saved
				// bounds when checking omissions as well as when indexing its rows.
				at: entry.owner ? (stored.after ?? 0) : undefined,
				bounds: stored.span as SeedEntry['span'],
				edit: stored.revision,
				savedStale: !!entry.owner && (stale || stored.stale),
			});
			entry.requestedAt = undefined;
			if (entry.owner) {
				entry.owner.after = stored.after ?? 0;
				entry.owner.revision = stored.revision;
				if (entry.owner.reload !== true) entry.owner.reload = outstanding(entry, entry.owner.after);
			}
			entry.error = error;
			// A concurrent contract still owes its first live read when fetching resumes.
			entry.stale =
				stale ||
				stored.stale ||
				(entry.read.restore === 'concurrent' && entry.inflight?.work === 'cache');
			// The saved contract may have used different tags, so its durable tag
			// marks need not describe an invalidation of the current contract.
			if (stale && !stored.stale) persisted!.mark(entry.key);
			reloadAll(reload);
		});

		entry.storage = disk;
		return disk;
	}

	function needsStorage(entry: Entry): boolean {
		return !!persisted && !entry.hasBase && entry.storage === 'unchecked' && entry.read.persist;
	}

	function restoreCached(entry: Entry): void {
		if (entry.paused && !entry.inflight?.work && needsStorage(entry)) {
			pending(entry).work = 'cache';
			restore(entry);
		}
	}

	function subscribePaused(entry: Entry, notify: () => void): () => void {
		// Each registration counts separately, even when a live reader shares its callback.
		const reader = () => notify();
		entry.subscribers.add(reader);
		entry.paused++;
		entry.served = true;
		restoreCached(entry);
		return () => {
			if (!entry.subscribers.delete(reader)) return;
			entry.paused--;
			if (!retired) idle(entry);
		};
	}

	/** Storage can supply the first value, or a fallback if a concurrent live read failed. */
	function restore(entry: Entry): void {
		if (typeof entry.storage === 'object') return;
		const disk = restoreValue(entry);
		const restored = (failure?: Failure) => {
			if (retired || entry.storage !== disk) return;
			entry.storage = 'checked';
			const read = entry.inflight!;
			const work = read.work;
			// A concurrent live request can still supply the value if applying the saved one failed.
			if (work === 'concurrent') {
				commitReached([entry], true);
				return;
			}
			read.work = null;
			if (failure) entry.error = failure.error;
			const fetch = !failure && work !== 'failed';
			const requested = work === 'restore' && (!entry.read.cancel || read.pinned);
			// Keep a waiting prefetch attached to the owner's replacement across publication.
			const replacement =
				(read.ready || read.finished) && entry.stale && outstanding(entry, entry.owner?.after ?? 0);
			if (
				fetch &&
				(read.refresh || replacement || (!entry.hasBase && (requested || hasDemand(entry))))
			)
				load(entry);
			const attempt = entry.attempt;
			commitReached([entry], true, read.ready || read.finished ? failure : undefined);
			// Showing a saved value can satisfy the last reader or start another attempt.
			if (!fetch || retired || entry.attempt !== attempt) return;
			if (entry.hasBase && hasDemand(entry) && isStale(entry) && load(entry)) touch(entry);
		};
		void disk.then(
			() => restored(),
			(error) => restored({ error }),
		);
	}

	/** Return whether a new attempt needs a snapshot. Joining an existing one changes nothing. */
	function load(entry: Entry, live = false): boolean {
		const pendingRead = pending(entry);
		if (!entry.read.cancel && hasDemand(entry)) pendingRead.pinned = true;
		const work = pendingRead.work;
		// A feed edit can make a bundled answer obsolete before its validator returns.
		const recheck = validatingWrite(work) && work.recheck;
		if (work && work !== 'cache' && !recheck) return false;
		displace(entry, pendingRead);
		const disk = !recheck && (needsStorage(entry) || typeof entry.storage === 'object');
		if (disk) {
			restore(entry);
			if (!live && entry.read.restore !== 'concurrent') {
				pendingRead.work = 'restore';
				return true;
			}
		}
		pendingRead.work = disk ? 'concurrent' : 'live';
		pendingRead.removed = undefined;
		const startedSeq = ++sequence;
		// A value is as old as the request that read it, so tabs compare loads by when they started.
		let startedAt = hostDateNow();
		const after = replica?.position() ?? 0;
		entry.attempt = startedSeq;
		const abort = (entry.abort = new AbortController());
		const { read } = entry;
		let requestedAt: number | undefined;
		let removed: RequestOrder['removed'];
		let releaseCopy: (() => void) | undefined;
		/** How many previews the attempt has sent, and which of them is shown. */
		let sent = 0;
		let shown = 0;
		const finish = (value?: unknown) => {
			releaseCopy?.();
			if (retired || entry.abort !== abort) return false;
			entry.preview = null;
			entry.abort = null;
			// A later deletion can also overtake validation after the owner sends the reply.
			if (removed) {
				if (entry.owner!.removedAt <= removed.at && !needsRecheck(entry, value, removed.keys))
					return true;
			} else if (entry.attempt === startedSeq || !needsRecheck(entry, value, pendingRead.removed))
				return true;
			invalidateEntry(entry, false, removed?.at);
			commitReached([entry], true);
			return false;
		};
		// A view's rows are placed by its window's bounds, which only its reply carries.
		const preview = isView(read)
			? undefined
			: (raw: unknown) => {
					const order = ++sent;
					// A validator that answers later must not put its value over one sent after it.
					const show = (value: unknown) => {
						if (order < shown || retired || entry.abort !== abort) return;
						shown = order;
						entry.preview = { value };
						touch(entry);
					};
					try {
						const value = ownerValidated(raw) ? raw : parse(read.output, raw);
						if (value instanceof Promise) void value.then(show, () => {});
						else show(value);
					} catch {
						// An invalid preview shows nothing; the reply still decides the read.
					}
				};
		void request(
			{ kind: 'read', name: read.name, input: wireInput(entry) },
			abort.signal,
			preview,
			entry,
		)
			.then((reply) => {
				const order = requestTimes.get(reply);
				removed = order?.removed;
				if (!reply.ok) throw new DataError(reply.code, reply.data, reply.issues);
				requestedAt = order?.at;
				releaseCopy = order?.release;
				if (order?.loadedAt !== undefined) startedAt = Math.min(startedAt, order.loadedAt);
				return ownerValidated(reply) ? reply.value : parse(read.output, reply.value);
			})
			.then(
				(value) => {
					if (!finish(value)) return;
					pendingRead.work = null;
					let failure: Failure | undefined;
					try {
						const change = changedAt(entry, value, Math.max(requestedAt ?? 0, after));
						if (change) invalidateEntry(entry, false, change);
						else {
							// A live answer supersedes storage even when it expired in transit.
							if (typeof entry.storage === 'object') entry.storage = 'checked';
							const age = hostDateNow() - startedAt;
							if (age >= read.expire) {
								forget(entry);
								entry.error = undefined;
								if (hasDemand(entry)) {
									// Yield to the expiry timer even when every answer expires in transit.
									pendingRead.work = 'expiry';
									scheduleExpiry(entry, 0);
								}
							} else {
								// A newer page can leave this same read needing a recheck.
								const reload = entry.owner && isView(read) ? new Set<Entry>() : undefined;
								adopt(entry, value, startedSeq, age, reload, { at: requestedAt });
								entry.requestedAt = requestedAt;
								save(entry);
								if (reload) reloadAll(reload);
							}
						}
					} catch (error) {
						if (typeof entry.storage === 'object') entry.storage = 'checked';
						failure = { error };
					}
					commitReached([entry], true, failure);
				},
				(error) => {
					if (!finish()) return;
					entry.error =
						error === undefined ? new Error('octane/data: read failed without a reason') : error;
					pendingRead.work = typeof entry.storage === 'object' ? 'failed' : null;
					commitReached([entry], true);
				},
			);
		return true;
	}

	/** Displace the attempt. Its readers stay until the replacement commits or no work remains. */
	function supersede(entry: Entry, keepRestore = false): number {
		if (!keepRestore && typeof entry.storage === 'object') {
			const retry =
				!entry.hasBase &&
				(entry.inflight?.work !== 'restore' || (entry.paused && !hasDemand(entry)));
			entry.storage = retry ? 'unchecked' : 'checked';
		}
		if (entry.inflight?.work === 'expiry') clearHostTimeout(entry.expireTimer);
		if (entry.abort) (cancelled ??= []).push(entry.abort);
		entry.abort = null;
		entry.preview = null;
		const read = entry.inflight;
		if (read) {
			displace(entry, read);
			read.work = null;
			read.pinned = false;
		}
		return (entry.attempt = ++sequence);
	}

	/** Protect a new load during notification. A nested caller can claim it even if this one throws. */
	function notifyPinned(entry: Entry, read: PendingRead, done: Promise<void>): void {
		if (!read.pinned) read.pinned = 'starting';
		try {
			touch(entry);
		} catch (error) {
			// This call throws before it can return the promise. Observe any later
			// rejection without changing the promise another caller may have joined.
			void done.catch(() => {});
			if (read.pinned === 'starting') {
				read.pinned = false;
				cancelAfterError(entry);
			}
			throw error;
		}
		if (read.pinned === 'starting') read.pinned = true;
	}

	function dropRefresh(entry: Entry, read: PendingRead): void {
		read.refresh = null;
		cancelAfterError(entry);
	}

	function cancelAfterError(entry: Entry): void {
		try {
			cancelUnused(entry);
		} catch {
			// Keep the original notification error if cancellation also notifies a subscriber.
		}
	}

	function cancelUnused(entry: Entry): void {
		if (
			(entry.abort || entry.inflight?.work === 'failed') &&
			entry.read.cancel &&
			!hasDemand(entry) &&
			!entry.inflight?.pinned &&
			!entry.inflight?.refresh
		) {
			supersede(entry);
			restoreCached(entry);
			touch(entry);
		}
	}

	/** Select the replacement before notifying readers or aborting the displaced request. */
	function invalidateEntry(entry: Entry, initial = false, shared?: true | number): void {
		if (entry.owner && entry.owner.reload !== true) entry.owner.reload = shared ?? true;
		entry.stale = true;
		const read = entry.inflight;
		if (!read?.refresh && read?.work === 'cache') return;
		const keepRestore = !!read?.refresh && typeof entry.storage === 'object';
		supersede(entry, keepRestore);
		// Marking an unread entry would persist a deletion.
		if (!shared && !keepRestore && !needsStorage(entry)) persisted?.mark(entry.key);
		if (initial) load(entry, keepRestore);
		else replace(entry, keepRestore);
	}

	function replace(entry: Entry, live = false): void {
		const read = entry.inflight;
		if (read?.refresh) read.refresh.replacement = true;
		if (read?.refresh || hasDemand(entry)) load(entry, live);
		else restoreCached(entry);
	}

	function invalidate(tags: readonly string[], reload: Set<Entry> | Entry[]): void {
		invalidateInactive(tags);
		persisted?.invalidated(tags);
		for (const entry of entries.values()) {
			if (!affects(entry, tags)) continue;
			if (Array.isArray(reload)) reload.push(entry);
			else reload.add(entry);
		}
	}

	function affects(entry: Entry, tags: Iterable<string>): boolean {
		for (const tag of tags) if (entry.tags.includes(tag) || entry.names.has(tag)) return true;
		return false;
	}

	/** A write's own tags plus its entity's name. */
	function writeTags(write: Write<any, any>, own: readonly string[]): readonly string[] {
		return write.effect ? [...own, write.effect.entity.name] : own;
	}

	/**
	 * Each read's entries by `lookupKey` of their input, so a render asking for
	 * a read again finds it without encoding the input. An entry leaves when it
	 * is evicted.
	 */
	const lookups = new Map<Read<any, any>, Map<string, Entry>>();
	function entryFor(read: Read<any, any>, input: unknown): Entry {
		const lookup = lookupKey(input);
		let byInput = lookup === null ? undefined : lookups.get(read);
		const found = byInput?.get(lookup!);
		if (found && entries.get(found.key) === found) return found;
		const key = entryKey(read.name, input);
		const entry = entries.get(key) ?? createEntry(read, input, key);
		if (lookup !== null) {
			if (!byInput) lookups.set(read, (byInput = new Map()));
			byInput.set(lookup, entry);
		}
		return entry;
	}

	function attach(entry: Entry) {
		entries.set(entry.key, entry);
		replica?.reopen(entry);
	}

	function createEntry(read: Read<any, any>, input: unknown, key: string): Entry {
		const tags = tagsFor(read.tags, input);
		const possible = replica ? pendingTags(read, tags) : tags;

		const created: Entry = {
			read,
			input,
			key,
			subscribers: new Set(),
			paused: 0,
			handle: {
				getSnapshot() {
					if (retired || fenced) return PENDING;
					const current = entries.get(key) ?? created;
					return (current.snapshot ??= buildSnapshot(current));
				},
				subscribe(notify, options) {
					if (retired) return () => {};
					// A handle outlives its entry's retention; observing it again restores the entry.
					const current = entries.get(key);
					if (current && current !== created) return current.handle.subscribe(notify, options);
					if (!current) {
						created.storage = 'unchecked';
						attach(created);
					}
					clearHostTimeout(created.keepTimer);
					created.keepTimer = undefined;
					if (options?.fetch === false) return subscribePaused(created, notify);
					// Age reloads a value only for the first fetching observer of a value already served.
					const aged = !hasDemand(created) && created.served && isStale(created);
					created.subscribers.add(notify);
					created.served = true;
					if ((!created.hasBase || created.stale || aged) && load(created)) touch(created);
					return () => {
						if (!created.subscribers.delete(notify)) return;
						if (retired) return;
						cancelUnused(created);
						idle(created);
					};
				},
				refresh() {
					if (retired) return NEVER;
					const current = entryFor(read, input);
					const active = pending(current);
					const join = active.work === 'concurrent';
					if (!join) displace(current, active);
					const requested = (active.finished ??= waiter());
					const previous = active.refresh;
					const refresh = (active.refresh = {
						waiter: requested,
						replacement: previous?.replacement ?? false,
					});
					if (join) active.pinned = true;
					else {
						try {
							invalidateEntry(current, true);
							notifyPinned(current, active, requested.promise);
						} catch (error) {
							// A subscriber may have started another refresh before throwing.
							if (current.inflight === active && active.refresh === refresh) {
								if (previous) {
									previous.replacement = refresh.replacement;
									active.refresh = previous;
								} else dropRefresh(current, active);
							}
							throw error;
						}
					}
					return requested.promise;
				},
			},
			tags,
			owner: replica && {
				scope: { tags: [...new Set(possible ?? tags)].sort(), dynamic: !possible },
				removedAt: 0,
				wireKey: undefined,
				reload: undefined,
				after: 0,
				revision: undefined,
				edit: undefined,
			},
			base: undefined,
			hasBase: false,
			names: new Set(),
			fetchedAt: 0,
			requestedAt: undefined,
			baseSeq: 0,
			recordSource: undefined,
			error: undefined,
			stale: false,
			served: false,
			attempt: 0,
			inflight: null,
			abort: null,
			keepTimer: undefined,
			expireTimer: undefined,
			preview: null,
			snapshot: null,
			span: null,
			storage: 'unchecked',
			projected: null,
			related: EMPTY as string[],
		};
		handles.set(created.handle, created);
		attach(created);
		adoptSeed(created);
		idle(created);
		return created;
	}

	/** Move every edit to a created record from its operation ID to the server's ID. */
	/**
	 * Move every edit to a created record from its operation ID to the server's
	 * ID. Writes already queued keep their order: the record's queue moves to the
	 * new key, and a later write that still names the operation ID is rewritten.
	 */
	function assignId(operation: Operation, serverId: string): void {
		const { entity } = operation.write.effect!;
		const local = operation.entityId;
		const localKey = `${entity.name}\n${local}`;
		const serverKey = `${entity.name}\n${serverId}`;
		assigned.set(localKey, serverId);
		for (const item of operations) {
			if (item.write.effect?.entity.name !== entity.name || item.entityId !== local) continue;
			item.entityId = serverId;
			item.input = renameId(entity, item.input, local, serverId);
			item.raw = renameId(entity, item.raw, local, serverId);
			item.draft = renameId(entity, item.draft, local, serverId);
		}
		const tail = queues.get(localKey);
		if (tail && !queues.has(serverKey)) {
			queues.set(serverKey, tail);
			const release = () => {
				if (queues.get(serverKey) === tail) queues.delete(serverKey);
			};
			tail.then(release, release);
		}
	}

	/** A confirmed write refreshes the reads it returned and marks the rest it affects stale. */
	function confirm(
		operation: Operation,
		reply?: DataReply & { ok: true },
		output?: unknown,
		receivedAt = hostDateNow(),
		dispatchedAt = sequence,
	): void {
		const { write } = operation;
		if (write.effect?.kind === 'create' && write.serverId) {
			if (output === undefined) {
				operation.gate?.reject(new DependencyError());
			} else {
				assignId(operation, write.serverId(output));
			}
		}
		operation.status = 'confirmed';
		operation.settledSeq = ++sequence;
		operation.gate?.resolve();
		// Views take a removal or a returned record into the shared table.
		// A reply that could not be read carries no record, and its views reload.
		const reload = new Set<Entry>();
		const { effect } = write;
		const order = reply && requestTimes.get(reply);
		const after = order?.started ?? replica?.position() ?? 0;
		const other = order?.writeChanges;
		const crossed = (entry: Entry) =>
			order?.at !== undefined &&
			(outstanding(entry, after) || (other && outstanding(entry, after, other)));
		// The returned record and bundled views write to the same tables.
		// If a view changed meanwhile, check those tables again at the server.
		let changed: Set<string> | undefined;
		if (
			order &&
			(effect || reply?.refreshed?.length) &&
			((other && other.latest > after) || (changes && changes.latest > after))
		) {
			for (const entry of entries.values()) {
				if (!isView(entry.read) || !crossed(entry)) continue;
				(changed ??= new Set()).add(entry.read.view.of.name);
				for (const [, entity] of entry.read.view.joins) changed.add(entity.name);
			}
		}
		let local: typeof effect;
		const apply = effect && !changed?.has(effect.entity.name);
		if (apply && effect.kind === 'remove') {
			deleteRecord(effect.entity, operation.entityId, reload, operation.id);
			local = effect;
		} else if (apply && write.record && output !== undefined) {
			const created = effect.kind === 'create';
			putRecord(
				effect.entity,
				write.record(output),
				{ seq: operation.settledSeq, at: undefined, edit: operation.id, savedStale: false },
				null,
				reload,
				created,
			);
			local = effect;
		}
		const refreshed = new Set<Entry>();
		const checks: Promise<() => Failure | undefined>[] = [];
		const later = new Set<Entry>();
		for (const item of reply?.refreshed ?? []) {
			const entry = wireEntry(entryKey(item.name, item.input));
			if (!entry) continue;
			// A change after receipt already called for a replacement. A change during
			// transport could be on either side of the write, so check the server again.
			if (crossed(entry) || (changed && matchesEntry(entry, changed))) {
				// An optimistic edit stays visible until a read accounts for its settlement.
				if (!effect && order?.at !== undefined && outstanding(entry, order.at))
					refreshed.add(entry);
				else reload.add(entry);
				continue;
			}
			// Another request, invalidation or write reply overtook this write. The server
			// gives no ordering between them, so reload rather than publishing an older value.
			const overtaken = attemptOf(entry) > dispatchedAt || (entry.owner?.removedAt ?? 0) > after;
			if (
				overtaken &&
				(entry.baseSeq <= dispatchedAt || entry.stale || entry.inflight || entry.span)
			) {
				reload.add(entry);
				continue;
			}
			if (typeof entry.owner?.reload === 'number') reload.delete(entry);
			refreshed.add(entry);
			if (!overtaken) {
				if (entry.inflight || entry.snapshot?.status === 'error') reached.add(entry);
				// The write owns the next answer. An older restore may contain a removed row.
				supersede(entry);
				pending(entry).work = { receivedAt, recheck: false };
			}
			const attempt = entry.attempt;
			const startedSeq = ++sequence;
			const apply = (valid: boolean, value?: unknown) => () => {
				if (retired || entries.get(entry.key) !== entry || entry.attempt !== attempt) return;
				const work = entry.inflight?.work;
				const recheck = validatingWrite(work) && work.recheck;
				if (!overtaken) {
					entry.inflight!.work = null;
					reached.add(entry);
				}
				// Validation time must not make this reply newer than a peer's value.
				const age = Math.max(0, hostDateNow() - receivedAt);
				try {
					if (
						!valid ||
						recheck ||
						age >= entry.read.expire ||
						attemptOf(entry) > startedSeq ||
						changedAt(entry, value, after) ||
						(other && changedAt(entry, value, after, other)) ||
						(overtaken && !sameWireValue(entry.base, value))
					) {
						later.add(entry);
					} else if (!overtaken) {
						adopt(entry, value, startedSeq, age, later, { edit: operation.id });
						// All recipients of this bundled value start with the same revision.
						if (entry.owner && order?.at !== undefined) {
							entry.owner.after = order.at;
							entry.owner.revision = String(order.at);
						} else replaced(entry, after);
						save(entry);
					}
				} catch (error) {
					return { error };
				}
			};
			checks.push(
				Promise.resolve()
					.then(() => (ownerValidated(reply) ? item.value : parse(entry.read.output, item.value)))
					.then(
						(value) => apply(true, value),
						() => apply(false),
					),
			);
		}
		// Reserve every read before running cancellation callbacks. Validate together and
		// publish the whole reply before notifying any reader.
		if (checks.length)
			void Promise.all(checks).then((apply) => {
				let failure: Failure | undefined;
				for (const commit of apply) {
					const issue = commit();
					failure ??= issue;
				}
				reloadAll(later);
				commitReached(undefined, true, failure);
			});
		const own = tagsFor(write.invalidates, operation.input);
		const tags = writeTags(write, own);
		invalidateInactive(tags);
		// Saved values no entry holds now are marked too, for the session that restores them.
		persisted?.invalidated(tags);
		for (const entry of entries.values()) {
			// A first load of a read that selects entities has no value yet to say which ones,
			// and may predate the write. Reads that select none are untouched unless a tag names them.
			const unknown = !entry.hasBase && entry.read.entities && tags.length > 0;
			if (
				effect?.kind === 'remove' &&
				order?.at &&
				entry.owner &&
				isView(entry.read) &&
				entry.owner.scope.tags.includes(effect.entity.name)
			)
				entry.owner.removedAt = Math.max(entry.owner.removedAt, order.at);
			if (refreshed.has(entry)) continue;
			const view = entry.span && local;
			if (unknown || affects(entry, view ? own : tags)) reload.add(entry);
			else if (view?.kind === 'remove' && affects(entry, tags)) {
				// Keep older bundled replies out. A live read can still supply an
				// unaffected list, so check its rows when it answers.
				const active = entry.inflight;
				if (!active?.work || active.work === 'live') {
					entry.attempt = operation.settledSeq;
					if (active?.work && !order?.at)
						active.removed = rememberRemoval(active.removed, view.entity.name, operation.entityId);
				} else reload.add(entry);
			}
		}
		reloadAll(reload);
		collect();
		if (durable.has(operation.write)) persisted!.unjournal(operation.id);
		// Only a local result or an assigned ID changes the edit before the bundled reads arrive.
		if (local || write.serverId) reachEdit(operation);
		commitReached();
	}

	/** The entry a reply for `key` belongs to: the read, or a view that asked for that window with its margin. */
	function wireEntry(key: string, scope?: string): Entry | undefined {
		const entry = entries.get(key);
		if (entry && (scope === undefined || scopeKey(entry.owner?.scope) === scope)) return entry;
		for (const candidate of entries.values()) {
			if (!candidate.span) continue;
			if (
				entryWireKey(candidate) === key &&
				(scope === undefined || scopeKey(candidate.owner?.scope) === scope)
			) {
				return candidate;
			}
		}
		return undefined;
	}

	function remove(operation: Operation): void {
		operations = operations.filter((item) => item !== operation);
		touchEdit(operation);
		if (durable.has(operation.write)) persisted!.unjournal(operation.id);
	}

	/** Name an uncertain write's outcome once a receipt has established it. */
	function settleOperation(operation: Operation, confirmed: boolean, value: unknown): void {
		if (confirmed) {
			confirm(operation, undefined, value);
		} else {
			remove(operation);
			operation.gate?.reject(new DependencyError());
		}
	}

	/** Ask the server whether it applied the journaled write `id`. */
	async function receipt(id: string) {
		const { receipt } = options.persist!.journal!;
		const reply = await request(
			{ kind: 'read', name: receipt.name, input: { operationId: id } },
			retiring.signal,
		);
		if (!reply.ok) throw new DataError(reply.code);
		return ownerValidated(reply)
			? (reply.value as { applied: boolean; value?: unknown })
			: parse(receipt.output, reply.value);
	}

	/** Settle an uncertain durable write by its receipt; one whose receipt cannot be read stays uncertain. */
	function settleByReceipt(operation: Operation): void {
		void receipt(operation.id).then(
			({ applied, value }) => {
				if (!retired && operation.status === 'uncertain')
					settleOperation(operation, applied, value);
			},
			() => {},
		);
	}

	/**
	 * Show the durable writes a previous session left unsettled, then settle
	 * each by its receipt. Nothing is sent again; a write whose receipt cannot be
	 * read stays uncertain, and in the journal for the next start.
	 */
	async function recover(journal: NonNullable<PersistOptions['journal']>): Promise<void> {
		const recovered: Operation[] = [];
		const obsolete: string[] = [];
		const journaled = await persisted!.recover();
		for (const item of journaled) {
			const { id, name, raw, order } = item;
			const write = journal.writes.find((each) => each.name === name);
			if (write) {
				try {
					// A shared owner validated the input of each write it gave one.
					const input =
						ownerValidated(journaled) && 'input' in item
							? item.input
							: await parse(write.input, raw);
					recovered.push(operationFor(id, write, input, raw, 'uncertain'));
					continue;
				} catch {
					// A compatible build may still recover this operation during the grace period.
				}
			}
			if (hostDateNow() - order[0] >= 30 * 24 * 60 * 60 * 1000) obsolete.push(id);
		}
		if (retired) return;
		// Recovered writes were submitted before anything this session submitted.
		if (recovered.length) {
			operations = [...recovered, ...operations];
			for (const operation of recovered) reachEdit(operation);
			commitReached();
		}
		for (const operation of recovered) settleByReceipt(operation);
		// Obsolete writes have no usable effect metadata. Check one receipt at a time.
		for (const id of obsolete) {
			if (retired) return;
			const outcome = await receipt(id).catch(() => undefined);
			if (retired || !outcome || typeof outcome.applied !== 'boolean') continue;
			if (outcome.applied) {
				replica?.invalidate(null);
				persisted!.invalidated([null]);
				seedsStale = true;
				reloadAll(new Set(entries.values()));
				commitReached();
			}
			persisted!.unjournal(id);
		}
	}

	/**
	 * `input` is the validated value the optimistic edit uses. `raw` is what the caller
	 * passed, and it is what crosses the wire: the server validates again, and a schema
	 * that transforms its input would refuse its own output.
	 */
	function operationFor(
		id: string,
		write: Write<any, any>,
		input: unknown,
		raw: unknown,
		status: Operation['status'],
	): Operation {
		const { effect } = write;
		const creates = effect?.kind === 'create';
		let entityId = effect ? (creates ? id : effect.entity.id(input)) : '';
		const serverId =
			effect && !creates ? assigned.get(`${effect.entity.name}\n${entityId}`) : undefined;
		if (serverId !== undefined) {
			// The caller still holds the operation ID of a record the server has since named.
			input = renameId(effect!.entity, input, entityId, serverId);
			raw = renameId(effect!.entity, raw, entityId, serverId);
			entityId = serverId;
		}
		return {
			id,
			write,
			input,
			raw,
			entityId,
			draft: creates
				? write.draft
					? write.draft(input, id)
					: { ...(input as object), [effect!.entity.key]: id }
				: undefined,
			gate: null,
			status,
			settledSeq: 0,
		};
	}

	/** Hold a record's queue behind a write. A create holds it until its outcome is known, even if uncertain. */
	function hold(operation: Operation, queueKey: string, sent: Promise<unknown>): void {
		let held = sent;
		if (operation.write.effect!.kind === 'create') {
			let resolve!: () => void;
			let reject!: (error: unknown) => void;
			const promise = new Promise<void>((done, fail) => {
				resolve = done;
				reject = fail;
			});
			promise.catch(() => {});
			operation.gate = { promise, resolve, reject };
			held = promise;
		}
		queues.set(queueKey, held);
		const release = () => {
			if (queues.get(queueKey) === held) queues.delete(queueKey);
		};
		held.then(release, release);
	}

	function send(write: Write<any, any>, input: unknown, raw: unknown): Promise<any> {
		const id = crypto.randomUUID();
		const operation = operationFor(id, write, input, raw, 'pending');
		const { effect } = write;
		operations.push(operation);
		touchEdit(operation);
		// A durable write is in the journal before it can reach the server.
		const journaled = durable.has(write)
			? persisted!.journal({ id, name: write.name, raw: operation.raw })
			: null;

		let dispatchedAt = 0;
		const deliver = () => {
			dispatchedAt = sequence;
			const own = tagsFor(write.invalidates, operation.input);
			const tags = writeTags(write, own);
			const local = effect && (effect.kind === 'remove' || write.record);
			const refresh: { name: string; input: unknown }[] = [];
			for (const entry of entries.values()) {
				if (refresh.length === MAX_REFRESH) break;
				const viewed = entry.span && local ? own : tags;
				if (hasDemand(entry) && affects(entry, viewed)) {
					refresh.push({ name: entry.read.name, input: wireInput(entry) });
				}
			}
			// Read at send time: a server-assigned ID may have replaced the operation ID.
			return request(
				{ kind: 'write', name: write.name, input: operation.raw, operationId: id, refresh },
				new AbortController().signal,
			);
		};
		const dispatch = journaled ? () => journaled.then(deliver) : deliver;

		// Writes to one entity are sent in submission order, so the last edit wins on the
		// server too. After a write that failed to arrive, the next is still sent; after a
		// refused create, writes to its record are refused unsent.
		const queueKey = effect ? `${effect.entity.name}\n${operation.entityId}` : undefined;
		const previous = queueKey === undefined ? undefined : queues.get(queueKey);
		const sent = previous
			? previous.then(dispatch, (error) => {
					if (retired || error instanceof DependencyError) throw error;
					return dispatch();
				})
			: dispatch();
		if (queueKey !== undefined) hold(operation, queueKey, sent);

		return sent.then(
			async (reply) => {
				if (retired) throw new DataRetiredError();
				if (!reply.ok) {
					remove(operation);
					operation.gate?.reject(new DependencyError());
					throw new DataError(reply.code, reply.data, reply.issues);
				}
				const receivedAt = hostDateNow();
				let output: unknown;
				try {
					output =
						write.output && !ownerValidated(reply)
							? await parse(write.output, reply.value)
							: reply.value;
				} catch (error) {
					// The server applied the write; only its reply is unreadable.
					if (!retired) confirm(operation, reply, undefined, receivedAt, dispatchedAt);
					throw error;
				}
				if (retired) throw new DataRetiredError();
				confirm(operation, reply, output, receivedAt, dispatchedAt);
				return output;
			},
			(error) => {
				if (retired) throw new DataRetiredError();
				if (error instanceof DependencyError) {
					// A create this write depended on was refused; it was never sent.
					remove(operation);
					operation.gate?.reject(error);
					throw error;
				}
				operation.status = 'uncertain';
				throw new DataUncertainError(id, error);
			},
		);
	}

	/** Each handle's entry, so a reader holding only the handle can wait for its load. */
	const handles = new WeakMap<ReadHandle<unknown>, Entry>();
	function prefetch(
		read: Read<any, any>,
		input: unknown,
		wait?: 'ready' | 'finished',
	): Promise<void> {
		if (retired) return NEVER;
		// A suspended reader waits for the account to be confirmed, then shows what is held.
		if (fenced) return fenced.lifted;
		const entry = entryFor(read, input);
		// Load when a first reader would: a value no one has been shown yet, such
		// as a seed a hydrating route prefetches, is not reloaded for its age.
		const current = entry.hasBase && !entry.stale && !(entry.served && isStale(entry));
		const work = entry.inflight?.work;
		const join = validatingWrite(work) || (wait === 'finished' && work === 'concurrent');
		if (current && !join) return Promise.resolve();
		const active = pending(entry);
		const started = load(entry);
		// After a live failure, a new caller can only join the pending restore.
		const done =
			wait === 'ready' || work === 'failed'
				? (active.ready ??= waiter()).promise
				: finished(active);
		if (started) notifyPinned(entry, active, done);
		else active.pinned = true;
		return done;
	}

	function end(): void {
		if (retired) return;
		retired = true;
		retiring.abort(new DataRetiredError());
		// Writes waiting on a create must settle too, or they would never end.
		for (const operation of operations) operation.gate?.reject(new DataRetiredError());
		operations = [];
		queues.clear();
		assigned.clear();
		records.clear();
		views.clear();
		selecting.clear();
		joining.clear();
		requested.clear();
		inflight.clear();
		reached.clear();
		seeds.clear();
		staleSeedTags = undefined;
		forms.clear();
		for (const entry of entries.values()) {
			release(entry);
			entry.abort?.abort();
			clearHostTimeout(entry.keepTimer);
			clearHostTimeout(entry.expireTimer);
			entry.snapshot = null;
		}
		try {
			for (const entry of entries.values()) for (const notify of [...entry.subscribers]) notify();
		} finally {
			entries.clear();
			changes = undefined;
			lookups.clear();
		}
	}

	const store: DataStore = {
		get retired() {
			return retired;
		},
		read(read: Read<any, any>, input?: unknown) {
			return retired ? RETIRED_HANDLE : entryFor(read, input).handle;
		},
		prefetch,
		write(write, input) {
			assertLive();
			let parsed: unknown;
			try {
				parsed = parse(write.input, input);
			} catch (error) {
				return Promise.reject(error);
			}
			// A synchronous validator keeps the optimistic edit in the caller's task.
			return parsed instanceof Promise
				? parsed.then((value) => {
						assertLive();
						return send(write, value, input);
					})
				: send(write, parsed, input);
		},
		form(write, key = '') {
			if (retired) return RETIRED_FORM;
			const formKey = `${write.name}\n${key}`;
			let handle = forms.get(formKey);
			if (!handle) {
				const run = (input: unknown) => store.write(write, input as any);
				handle = createFormHandle(
					write,
					key,
					formOutcome,
					run,
					() => {
						if (forms.get(formKey) === handle) forms.delete(formKey);
					},
					retiring.signal,
				);
				if (formOutcome.outcome && handle.getSnapshot().error !== null) {
					formOutcome = { ...formSeed, outcome: null };
				}
				forms.set(formKey, handle);
			}
			return handle;
		},
		invalidate(tags) {
			assertLive();
			// The tag scan visits each entry once. Only deduplicate when other reads changed too.
			const changed: Entry[] = [];
			invalidate([...tags], changed);
			for (const entry of changed) invalidateEntry(entry);
			if (reached.size === 0) return commit(changed);
			for (const entry of changed) reached.add(entry);
			commitReached();
		},
		settle(operationId, confirmed, value) {
			assertLive();
			const operation = operations.find((item) => item.id === operationId);
			if (operation?.status !== 'uncertain') return;
			settleOperation(operation, confirmed, value);
			// Other tabs showing this write settle it too.
			settled?.(operationId, confirmed, value);
		},
		publish(read, input, value) {
			assertLive();
			if (isView(read)) {
				throw new TypeError(
					'octane/data: a view needs its fetched window, so it cannot be published',
				);
			}
			const entry = entryFor(read, input);
			const attempt = supersede(entry);
			// Taken now, as a load does: a write confirmed while this validates is newer.
			const startedSeq = ++sequence;
			const current = () => !retired && entry.attempt === attempt;
			const after = replica?.position();
			if (entry.owner && after === undefined) entry.owner.after = undefined;
			pending(entry).work = 'publish';
			const done = Promise.resolve()
				.then(() => parse(read.output, value))
				.then(
					(parsed) => {
						if (!current()) return;
						entry.inflight!.work = null;
						let failure: Failure | undefined;
						try {
							const change = changedAt(entry, parsed, after ?? 0);
							if (change) invalidateEntry(entry, false, change);
							else {
								adopt(entry, parsed, startedSeq);
								// A new whole value can follow another tab’s edit at the same read position.
								replaced(entry, after);
								save(entry);
							}
						} catch (error) {
							failure = { error };
						}
						commitReached([entry], false, failure);
					},
					(error) => {
						if (current()) {
							entry.inflight!.work = null;
							if (entry.owner) entry.owner.reload = true;
							if (entry.hasBase) entry.stale = true;
							replace(entry);
							commitReached([entry]);
						}
						throw error;
					},
				);
			touch(entry);
			return done;
		},
		forget(read, input) {
			assertLive();
			const key = entryKey(read.name, input);
			discardSeed(key);
			const forgotten = persisted ? persisted.forget(key) : Promise.resolve();
			const entry = entries.get(key);
			if (!entry) replica?.forget(key);
			if (entry) {
				supersede(entry);
				entry.storage = 'checked';
				if (entry.owner) entry.owner.reload = true;
				forget(entry);
				entry.error = undefined;
				release(entry);
				touch(entry);
				idle(entry);
			}
			return forgotten;
		},
		dehydrate() {
			const now = hostDateNow();
			const seed: SeedEntry[] = [];
			for (const entry of entries.values()) {
				const age = now - entry.fetchedAt;
				if (!entry.hasBase || age >= entry.read.expire) continue;
				const { span } = entry;
				seed.push({
					name: entry.read.name,
					input: entry.input,
					age,
					value: span ? confirmedRows(entry) : project(entry, true),
					span: span ? { start: span.start, first: span.first, last: span.last } : undefined,
					stale: entry.stale,
				});
			}
			// devalue escapes `<`, so the text cannot close the script element holding it.
			return devalue.stringify({ reads: seed, form: formSeed, cursors });
		},
		retire() {
			if (retirement) return retirement;
			retirement = persisted ? persisted.clear() : Promise.resolve();
			retirement.catch(() => {});
			end();
			return retirement;
		},
		dispose() {
			if (retirement) return retirement;
			if (!disposal) {
				disposal = persisted ? persisted.dispose() : Promise.resolve();
				end();
			}
			return disposal;
		},
	};
	internals.set(store, {
		listen: options.listen,
		retired: retiring.signal,
		persisted,
		seeded: new Map(parsed?.cursors),

		changedAt,
		required: (tags, since) => changes?.required(tags, since),
		resetOwner() {
			// A replacement owner has its own clock. A local fallback has none.
			changes = undefined;
			for (const change of touched.values()) change.edit = 0;
			for (const table of records.values())
				for (const row of table.values()) {
					row.source.at = undefined;
					row.minimum = undefined;
				}
			for (const entry of entries.values()) {
				entry.requestedAt = undefined;
				if (entry.recordSource) entry.recordSource.at = undefined;
				if (entry.owner) {
					entry.owner.after = undefined;
					entry.owner.removedAt = 0;
					entry.owner.revision = undefined;
					entry.owner.edit = undefined;
					if (typeof entry.owner.reload === 'number') entry.owner.reload = true;
				}
			}
		},
		invalidateFromOwner(tags, at, admission = false) {
			const affected = tags && ('get' in tags ? tags : new Set(tags));
			if (affected?.size === 0) return;
			if (affected) invalidateSeeds(affected.keys(), false);
			else seedsStale = true;
			(changes ??= new replica!.TagChanges()).record(affected, at);
			for (const entry of entries.values()) {
				// The first owner request starts after admission. A seed or a
				// local publish can predate changes reported with that admission.
				const local = admission && entry.owner?.after === undefined;
				if (admission && !local && (!entry.hasBase || entry.baseSeq !== 0)) continue;
				const unknown = local && entry.owner?.scope.dynamic && entry.inflight;
				if (affected && !unknown && !matchesEntry(entry, affected)) continue;
				reached.add(entry);
				if (admission && !local && entry.inflight) entry.stale = true;
				else
					invalidateEntry(
						entry,
						false,
						Array.isArray(tags) && !unknown ? at : (outstanding(entry, 0) ?? true),
					);
			}
			commitReached();
		},
		needsOwnRead(entry) {
			const { reload: change, scope } = entry.owner!;
			if (typeof change !== 'number' || !touched.size) return change === true;
			// Even an empty list could join a request that saw a row before its
			// removal. Check when sharing, without visiting every list on each edit.
			for (const name of entry.names) if ((touched.get(name)?.edit ?? 0) >= change) return true;
			for (const name of scope.tags) if ((touched.get(name)?.edit ?? 0) >= change) return true;
			return false;
		},
		editable(entry) {
			// Keep editing an otherwise idle copy while refresh alone needs the load.
			return (
				canReceiveValue(entry) ||
				(!!entry.abort &&
					!!entry.inflight?.refresh?.replacement &&
					!entry.inflight.pinned &&
					!hasDemand(entry))
			);
		},
		discardSeed,
		entries,
		reloadPending(name, reload, at) {
			for (const entry of inflight) {
				const read = entry.inflight!;
				if (
					!read.work ||
					!entry.read.entities ||
					(entry.hasBase && !entry.names.has(name)) ||
					later(entry, at)
				)
					continue;
				// Combine edits while a write validates, unless a caller needs the replacement now.
				// Remember the conflict even if expiry clears the names before validation finishes.
				if (!validatingWrite(read.work) || !entry.hasBase || read.finished) {
					reload.add(entry);
					continue;
				}
				if (read.work.recheck) continue;
				read.work.recheck = true;
				entry.stale = true;
				reached.add(entry);
			}
		},
		later,
		record(entity, id, value, reload, at) {
			const key = `${entity.name}\n${id}`;
			// Snapshot the readers before editing any of them changes the index.
			const held = [...selectors(key)];
			const views = viewEntries(entity.name);
			const old = records.get(entity.name)?.get(id);
			const counts = (entry: Entry, row: unknown) =>
				inSpan(entry, row) || (entry.span!.start > 0 && above(entry, row));
			if (
				!old &&
				!joining.has(key) &&
				(value === null || ![...views].some((entry) => counts(entry, value)))
			)
				return held;
			let order: number | undefined;
			if (at !== undefined && changes && changes.latest > at) {
				// A shared record cannot take two versions. Keep the newer one and
				// recheck readers that needed the edit but missed the later change.
				const affected = [...held, ...selectors(key, joining)];
				for (const entry of views)
					if ((old && counts(entry, old.value)) || (value !== null && counts(entry, value)))
						affected.push(entry);
				for (const entry of affected) {
					const newer = later(entry, at);
					if (newer === 'replaced') {
						for (const other of affected) if (!later(other, at)) reload.add(other);
						return [];
					}
					// Keep an edit to a stale row older than the load already replacing it.
					if (newer) order = old?.source.seq ?? 0;
				}
			}
			if (value === null) deleteRecord(entity, id, reload, at);
			else
				putRecord(
					entity,
					value,
					{ seq: order ?? ++sequence, at, edit: at, savedStale: false },
					null,
					reload,
					true,
				);
			return held;
		},
		rebase(entry, value, edited, reload, age = 0, requestedAt, fromFeed) {
			if (edited) {
				// The rest of the value is as old, and as stale, as before, and of the same request.
				const { stale } = entry;
				adopt(entry, value, entry.baseSeq, hostDateNow() - entry.fetchedAt, reload, {
					preserveOrder: true,
					partial: true,
				});
				entry.stale = stale;
				editedAt(entry, requestedAt);
				reconcile(entry, null, requestedAt, reload, false);
			} else {
				supersede(entry);
				adopt(entry, value, ++sequence, age, reload, { at: requestedAt });
				if (requestedAt === undefined) replaced(entry, fromFeed ? replica?.position() : 0);
				entry.requestedAt = requestedAt;
				idle(entry);
			}
			save(entry);
		},
		held(entry) {
			if (!entry.hasBase || entry.stale || !canReceiveValue(entry, entry.fetchedAt) || entry.span)
				return null;
			return {
				name: entry.read.name,
				input: entry.input,
				value: project(entry, true),
				at: entry.fetchedAt,
			};
		},
		onSeed(notify) {
			seededHere = notify;
		},
		wireEntry,
		follow(operation) {
			operations.push(operation);
			const { effect } = operation.write;
			// Edits here to another tab's new record wait for its outcome, as they would there.
			if (effect?.kind === 'create')
				hold(operation, `${effect.entity.name}\n${operation.entityId}`, NEVER);
			touchEdit(operation);
		},
		operation: (id) => operations.find((item) => item.id === id),
		operationFor,
		confirm,
		remove(operation) {
			remove(operation);
			operation.gate?.reject(new DependencyError());
		},
		settleOperation,
		resettle() {
			for (const operation of operations)
				if (operation.status === 'uncertain' && durable.has(operation.write))
					settleByReceipt(operation);
		},
		onSettle(notify) {
			settled = notify;
		},
		loading(handle, wait) {
			const entry = handles.get(handle);
			if (!entry) return NEVER;
			return prefetch(entry.read, entry.input, wait);
		},
		fence(on) {
			if (on === !!fenced) return;
			if (on) {
				let lift!: () => void;
				fenced = { lifted: new Promise<void>((resolve) => (lift = resolve)), lift };
			} else {
				fenced!.lift();
				fenced = null;
			}
			for (const entry of entries.values()) for (const notify of [...entry.subscribers]) notify();
		},
		finish(reload, changed, names, tags, at) {
			if (tags?.length) invalidate(tags, reload);
			if (tags && names.size > 0) {
				if (replica) {
					const order = at ?? replica.position() ?? 0;
					for (const name of names) {
						const change = lastChange(name);
						change.edit = Math.max(change.edit, order);
					}
				}
				invalidateInactive(names, at);
				// Saved copies not updated here must restore stale.
				persisted?.invalidated([...names], at);
			}
			reloadAll(reload);
			// A pending reply can introduce a row this event already removed from the server,
			// even if the current read or view has never held that row, so a reply that
			// predates the change is overtaken. A validating write checks these marks before it commits.
			for (const name of names) lastChange(name).seq = ++sequence;
			commitReached(changed);
		},
	});
	return store;
}
