/**
 * One owner of an account's data for several stores, such as one per tab.
 * Each tab keeps a replica: an ordinary store that renders, evaluates views and
 * shows its own edits in the task that made them. The owner makes every
 * request, holds every feed connection, and tells each replica what the
 * others did, so every tab shows the same confirmed values, the same pending
 * edits and the same rollbacks.
 *
 * Owner and replicas talk over message ports: a `MessageChannel` in one
 * realm, a SharedWorker's ports across tabs, or a dedicated Worker's port for
 * one page. Messages are structured-cloned.
 *
 * Invariants:
 * - The owner sends each write once, for the replica that made it. Every other
 *   replica shows it from the moment it is sent, and settles it as that
 *   replica does: confirmed with the same reply, refused, or uncertain until
 *   one of them settles it.
 * - A read's request runs while a replica waits on it. A replica lets go of one
 *   when its store does, as a local store aborts its transport's signal; the
 *   owner aborts its own transport's once the last replica waiting has. Each
 *   preview the transport sends reaches every replica waiting, and one that
 *   joins later starts from the newest.
 * - Equal reads in flight share a request. An independent reload starts a
 *   new one. An owner invalidation stops sharing older matching requests
 *   before any replica can ask for a replacement. The newest read
 *   started for a key replaces the value of each replica that holds it and is
 *   not loading it itself; an older one finishing later does not, and its value
 *   is never saved over the newer one's.
 * - A read's value crosses to a tab once. Where the tab's validator returns the
 *   value it was given, the owner saves its own copy of it and the tab sends
 *   none back.
 * - Each write's receipt is looked up once per owner, and every tab that asks
 *   for it settles the write by that answer.
 * - One upstream connection serves every replica listening to a feed with
 *   the same parameters; it closes when the last one stops.
 * - With `fence`, the origin has one account at a time. Its record, the
 *   account and a generation that increases with every sign-in and sign-out,
 *   is durable before any replica hears of it. An owner serves only while its
 *   account is the recorded one; once another is signed in, or this one is
 *   signed out, each of its replicas is retired and nothing it had in flight
 *   reaches one.
 */
import {
	parse,
	FEED_HISTORY,
	invalidatedTags,
	TagChanges,
	type Feed,
	type FeedFrame,
	type FeedRequest,
	type Listener,
	type Read,
	type Transport,
	type StandardSchema,
	type Write,
	type DataReply,
	type DataRequest,
} from './contracts.js';
import { clearHostTimeout, hostDateNow, postHostTask, setHostTimeout } from '../host-task.js';
import {
	canReceiveValue,
	createStore,
	DataRetiredError,
	entryKey,
	entryWireKey,
	finished,
	internals,
	needsRecheck,
	rememberRemoval,
	requestTimes,
	sharedFrames,
	ownerValidated,
	validatedReplies,
	type DataStore,
	type DataStoreOptions,
	type Entry,
	scopeKey,
	type ReadScope,
	type RequestOrder,
	type PersistenceFactory,
} from './store.js';
import {
	createPersistence,
	RECENT_EDITS,
	done,
	request as settled,
	schemaShape,
	shape,
	type Persistence,
	type PersistOptions,
	type Journaled,
	type Saving,
} from './persist.js';
import { DATA_WORKER_PATH } from './worker-path.js';
import { jsonExact } from './codec.js';

/** The part of a `MessagePort` the owner and its replicas use. */
export interface OwnerPort {
	postMessage(message: unknown): void;
	addEventListener(type: 'message', listener: PortListener): void;
	start?(): void;
	close?(): void;
}

type PortListener = (event: { readonly data: unknown }) => void;

/** Each admission belongs to one lifetime of the account, even if its recorded generation is reused. */
interface Grant {
	readonly account: string | null;
	readonly ready: Promise<number>;
}

/** Pending promises hold this connection so closing it releases the port even if transport never settles. */
interface Connection {
	/** The copies this tab can still use for a save, by request order. */
	copies: Map<number, string> | undefined;
	port: OwnerPort | null;
	receive: PortListener | null;
	retryStart: boolean;
	greeted: boolean;
	/** By write name, the entity it removes, if any. */
	effects: ReadonlyMap<string, string | undefined> | undefined;
	feedsThrough: number;
	/** Messages already delivered while checking the account or sending missed changes. */
	pending: ToOwner[] | null;
	next: number;
	/** The grant for queued changes after close and for a silent tab that speaks again. */
	grant: Grant | null;
}

// Even if the host keeps a closed port, its listener must release the owner.
function listenerFor(connection: Connection): PortListener {
	return (event) => connection.receive?.(event);
}

/** A local edit ends sharing only for matching requests. A selector whose
 * tags depend on the reply is indexed under null until the reply arrives. */
function byTag<T extends { readonly tags: readonly string[] | null }>() {
	const index = new Map<string | null, Set<T>>();
	const unknown = [null];
	function remove(item: T) {
		for (const tag of item.tags ?? unknown) {
			const matches = index.get(tag);
			if (matches?.delete(item) && !matches.size) index.delete(tag);
		}
	}
	return {
		add(item: T) {
			for (const tag of item.tags ?? unknown) {
				let matches = index.get(tag);
				if (!matches) index.set(tag, (matches = new Set()));
				matches.add(item);
			}
		},
		remove,
		matching: (tag: string | null) => index.get(tag),
		clear: () => index.clear(),
	};
}

/** Retain the last value’s coverage and any request still owed across eviction. */
interface Repeat {
	readonly key: string;
	readonly after: number;
	readonly tags: readonly string[];
	reload: true | number | undefined;
}
function requestKey(kind: string, key: string) {
	return kind + '\n' + key;
}
// Equal wire requests compete for one shared reply. Local intent and
// queued waiters still belong to the specific set of tags they requested.
function scoped(scope: string, key: string) {
	return scope + '\n' + key;
}
function repeatKey(entry: Entry) {
	return scoped(scopeKey(entry.owner!.scope), requestKey('read', entryWireKey(entry)));
}

/** What a replica sends its owner. */
type ToOwner =
	/**
	 * A tab's first message: the account it signs in as, where the owner
	 * fences by account, and its build's contracts, which must match the first
	 * build the owner served.
	 */
	| {
			readonly t: 'hello';
			readonly effects?: readonly (string | readonly [write: string, removes: string])[];
			readonly account: string | undefined;
			readonly identity: string;
			/** The tab reads a message sent as JSON text, which an earlier one does not. */
			readonly text?: true;
	  }
	/** Sign the account out, in every tab. */
	| { readonly t: 'retire' }
	/** Drop only this replica; its account and other replicas remain live. */
	| { readonly t: 'disconnect' }
	/** Is the account still signed in? Asked by a tab resuming from being frozen. */
	| { readonly t: 'ping' }
	/** A call to the account's persistence, which the owner alone writes; `id` 0 wants no answer. */
	| {
			readonly t: 'persist';
			readonly id: number;
			readonly op: PersistOp;
			readonly args: readonly unknown[];
	  }
	| {
			readonly t: 'request';
			readonly id: number;
			readonly request: DataRequest;
			readonly removedId?: string | undefined;
			/** True requires a new request. A number identifies the shared change still awaiting a replacement. */
			readonly fresh: boolean | number;
			/** This reader cannot join a load already this old. */
			readonly expire?: number | undefined;
			/** Tags and entity names this read can select. Older replicas omit them. */
			readonly scope?: ReadScope | undefined;
			/** A write's receipt, which every tab asking for it shares. */
			readonly receipt: boolean;
			/** This tab saves the read's value, so the owner keeps its reply to save for it. */
			readonly keep?: boolean;
	  }
	/** An evicted read still owes this tab a result newer than the pending request. */
	| { readonly t: 'exclude'; readonly key: string; readonly scope: string }
	| { readonly t: 'unused'; readonly at: number }
	/** This tab no longer waits on the request it sent as `id`. */
	| { readonly t: 'cancel'; readonly id: number }
	| { readonly t: 'listen'; readonly id: number; readonly request: FeedRequest }
	| { readonly t: 'unlisten'; readonly id: number }
	/** A value this tab holds, loaded at `at`, for the others: a seed, or one newer than a seed offered. */
	| Offer
	| {
			readonly t: 'settle';
			readonly op: string;
			readonly confirmed: boolean;
			readonly value: unknown;
	  };

/**
 * A value a replica holds, loaded at `at` (a wall-clock time every tab and the
 * owner share): one a server render seeded, or one newer than a value offered.
 * A replica holding an older value takes it; one holding a newer value offers
 * its own back.
 */
interface Offer {
	readonly t: 'offer';
	readonly tags?: readonly string[] | null;
	readonly scope?: string | undefined;
	readonly name: string;
	readonly input: unknown;
	readonly value: unknown;
	readonly at: number;
	/**
	 * The value is what the tab's own schema made of it, and a clone keeps it
	 * as it is. Every tab an owner serves runs one build, so another takes it as it came.
	 */
	readonly validated?: boolean;
}

/** What an owner sends a replica. */
type ToReplica =
	| {
			readonly t: 'invalidate';
			readonly tags: readonly string[] | ReadonlyMap<string, number> | null;
			readonly at: number;
	  }
	/** The account is signed in; this replica may show what it holds. */
	| {
			readonly t: 'live';
			readonly at?: number;
			readonly missed?: ReadonlyMap<string, number> | null | undefined;
	  }
	/** The account was signed out, or another signed in: show nothing more. */
	| { readonly t: 'retired' }
	/** This tab cannot share the owner: its build's contracts differ, or the account cannot be recorded. */
	| { readonly t: 'refused' }
	/** The answer to a call to the account's persistence; a restored value may be validated, as a reply's is. */
	| {
			readonly t: 'persisted';
			readonly id: number;
			readonly value: unknown;
			readonly validated?: boolean;
	  }
	| (RequestOrder & {
			readonly crossed?: string;
			readonly t: 'reply';
			readonly id: number;
			readonly reply: DataReply;
			/** The owner kept the value: a tab that validates it unchanged saves it without sending it back. */
			readonly kept?: boolean;
			/** The owner validated the value with the tab's own output schema. */
			readonly validated?: boolean;
	  })
	| { readonly t: 'failed'; readonly id: number; readonly error: unknown }
	/** A provisional value of the read asked for as `id`, ahead of its reply. */
	| {
			readonly t: 'preview';
			readonly id: number;
			readonly value: unknown;
			readonly validated?: boolean;
	  }
	| {
			readonly t: 'frame';
			readonly id: number;
			readonly frame: FeedFrame;
			readonly at?: number;
			readonly tags?: readonly string[];
			readonly validated?: boolean;
	  }
	| { readonly t: 'end'; readonly id: number; readonly error?: unknown }
	/** Another replica loaded a read. */
	| {
			readonly t: 'value';
			readonly removed?: RequestOrder['removed'];
			readonly loadedAt?: number;
			readonly scope?: string | undefined;
			readonly name: string;
			readonly input: unknown;
			readonly value: unknown;
			/** When the request that read it started; an owner from an older build leaves it out. */
			readonly at?: number;
			/** The owner kept the value, and validated it, as for a reply. */
			readonly kept?: boolean;
			readonly validated?: boolean;
	  }
	/** A value another replica holds, which the owner passes on as it came. */
	| Offer
	/** Another replica sent a write. */
	| { readonly t: 'write'; readonly op: string; readonly name: string; readonly raw: unknown }
	/** How a write another replica sent ended: its reply, or uncertain. */
	| (RequestOrder & {
			readonly crossed?: string;
			readonly t: 'outcome';
			readonly name?: string;
			readonly op: string;
			readonly reply: DataReply | null;
			readonly validated?: boolean;
	  })
	| {
			readonly t: 'settle';
			readonly op: string;
			readonly confirmed: boolean;
			readonly value: unknown;
	  };

export interface DataOwner {
	/** Mark matching reads stale in every replica. A fenced owner needs an account first. */
	invalidate(tags: readonly string[]): void;
	/** Serve a replica connected through `port`. */
	connect(port: OwnerPort): void;
	/** Permanently release a closed port and its share of pending reads and feeds. */
	disconnect(port: OwnerPort): void;
	/** In explicit-fence mode, activate or revoke an account from trusted host code. */
	activate(account: string | null): Promise<void>;
}

interface Copy {
	readonly value: object;
	users: number;
}

/** One request the owner made, shared by every replica that asked for it while it ran. */
interface Asking {
	readonly scope: string;
	readonly key: string;
	excluded: WeakSet<OwnerPort> | undefined;
	/** A deletion overtook this request. Its readers can share a recheck after it answers. */
	removed: RequestOrder['removed'];
	/** A custom selector can depend on the reply, so any tag could match. */
	readonly tags: readonly string[] | null;
	/** Order and wall time at dispatch. Only wall time measures age. */
	readonly at: number;
	readonly loadedAt: number;
	/** Each replica still waiting on it, with the ID it asked under; the rest are told a read's value. */
	waiting: Array<readonly [Connection, number]>;
	/** Whether a tab that asked saves the read's value. */
	keep: boolean;
	copy: Copy | undefined;
	/** Aborts the transport once no replica waits. */
	readonly abort: AbortController;
	/** The newest preview sent, for a replica that joins after it. */
	preview: { readonly value: unknown; readonly validated: boolean } | null;
	/** The previews still being validated, which go out in the order they came. */
	previewing: Promise<void>;
}

interface Upstream {
	readonly members: Map<OwnerPort, number>;
	readonly abort: AbortController;
	cursor: string | null;
}

/** Tabs may save the same shared edits in different batches. Keep only
 * enough recent steps to recognize a second copy. A missed or independent
 * edit makes two copies different even if their latest event is the same. */
interface Revision {
	readonly edit: number | string | undefined;
	revision: string | undefined;
	copies: WeakMap<Connection, string> | undefined;
}

/** Count the edits this tab has already saved through another tab. */
function appliedEdits(
	recent: Revision[] | undefined,
	connection: Connection,
	saving: Saving,
): number | 'duplicate' | 'conflict' {
	if (!recent) return 'conflict';
	let index = recent.findIndex(
		(r) => r.revision === saving.previous || r.copies?.get(connection) === saving.previous,
	);
	if (index < 0) return 'conflict';
	let count = 0;
	const edits = saving.edit;
	if (edits) {
		while (count < edits.length && recent[index + 1]?.edit === edits[count]) {
			index++;
			count++;
		}
		if (count === edits.length) {
			(recent[index]!.copies ??= new WeakMap()).set(connection, saving.revision!);
			if (index + 1 < recent.length) return 'duplicate';
		}
	}
	return index + 1 === recent.length ? count : 'conflict';
}

interface Interests {
	/** Last queued listener or potential reader for each scope. */
	readonly latest: Map<string, number>;
	/** A later reader can require a newer change or a shorter lifetime. */
	readonly previous: (number | undefined)[];
	/** Reuse the encoded inputs when dispatching the indexed messages. */
	readonly keys: string[];
}

function indexInterest(index: Interests, message: ToOwner, at: number): void {
	if (message.t === 'listen') {
		const key = entryKey(message.request.name, message.request.params);
		index.keys[at] = key;
		index.latest.set(`listen\n${key}`, at);
	} else if (
		message.t === 'request' &&
		message.request.kind !== 'write' &&
		(message.receipt || message.fresh !== true)
	) {
		const key = entryKey(message.request.name, message.request.input);
		index.keys[at] = key;
		const read = scoped(scopeKey(message.scope), requestKey(message.request.kind, key));
		if (!message.receipt && (typeof message.fresh === 'number' || message.expire !== undefined))
			index.previous[at] = index.latest.get(read);
		index.latest.set(message.receipt ? `receipt\n${read}` : read, at);
	}
}

/**
 * The owner of an account's data: its transport, and its listener for feeds.
 * Replicas connect to it with `createReplica`.
 */
export function createDataOwner(options: {
	readonly transport: Transport;
	readonly listen?: Listener | undefined;
	/**
	 * Serve only while this owner's account is the origin's, recorded in IndexedDB.
	 * Explicit mode requires the trusted host to authenticate port/account admission and keep
	 * one owner instance per active grant. A fresh owner can adopt the durable grant when
	 * replacing a stopped worker.
	 */
	readonly fence?: boolean | 'explicit' | undefined;
	/**
	 * The signed-in account's encrypted cache and write journal. The owner is
	 * their only writer, so every tab shares one budget and one journal.
	 */
	readonly persist?: ((account: string) => PersistOptions) | undefined;
	/**
	 * Every read, write and feed the app uses, as `createReplica` takes them.
	 * With them, the owner validates what the server sends with the build's
	 * schemas, for tabs of the same build, which then adopt it without
	 * validating it on the page: each read's reply and previews, each write's
	 * output and the reads its reply returns, and each feed event.
	 */
	readonly contracts?: ReadonlyArray<Contract> | undefined;
}): DataOwner {
	const { transport, listen, fence } = options;
	const outputs = new Map<string, Read<any, any>>();
	const writeContracts = new Map<string, Write<any, any>>();
	const feedContracts = new Map<string, Feed<any, any>>();
	for (const contract of options.contracts ?? []) {
		if (contract.kind === 'read') outputs.set(contract.name, contract);
		else if (contract.kind === 'write') writeContracts.set(contract.name, contract);
		else feedContracts.set(contract.name, contract);
	}
	/** Whether the tabs served, all of one build, share this owner's contracts. */
	let validating = false;
	/** The replies and frames whose values this owner validated. */
	const validated = new WeakSet<object>();
	/** What this owner validated that JSON keeps exactly: a reply, frame, restored value or preview. */
	const exact = new WeakSet<object>();
	/** The read replies in `exact` whose request's input JSON keeps exactly beside them. */
	const exactBeside = new WeakSet<object>();
	/** No objects: `jsonExact` reads it for a primitive, which it never adds. */
	const NONE = new Set<object>();
	/** `value` through `schema`, or `NOT` where it fails, and the tab validates it, reporting what was wrong. */
	const parsed = async (schema: StandardSchema<unknown, unknown>, value: unknown) => {
		try {
			return await parse(schema, value);
		} catch {
			return NOT;
		}
	};
	/**
	 * `checked`, holding the schema outputs `outputs`, where they survive the
	 * trip to a tab unchanged, or `null`. Where JSON keeps all of `checked`
	 * exactly, that one walk proves it, and marks `checked` so its message goes
	 * as text without a second. Each output is walked with what holds it: one
	 * reached twice stays one object in a clone, but JSON would copy it. The
	 * same walk goes on into `beside`, to prove JSON keeps it apart from `checked`.
	 */
	const survives = <T extends object>(
		checked: T,
		outputs: unknown[],
		beside?: unknown,
	): T | null => {
		const seen = new Set<object>();
		if (!jsonExact(checked, seen)) return outputs.every(cloneable) ? checked : null;
		exact.add(checked);
		if (beside !== undefined && jsonExact(beside, seen)) exactBeside.add(checked);
		return checked;
	};
	/**
	 * Whether JSON keeps `message` exactly, from what `exact` knows: JSON's
	 * primitives beside at most one object, which `exact` holds.
	 */
	const known = (message: object): boolean => {
		let held = false;
		for (const key in message) {
			const item = (message as Record<string, unknown>)[key];
			if (typeof item !== 'object' || item === null) {
				if (!jsonExact(item, NONE)) return false;
			} else if (held || !exact.has(item)) return false;
			else held = true;
		}
		return true;
	};
	/** A read's reply as the tabs should take it: validated here, where the value survives the trip. */
	const check = async (name: string, reply: DataReply, input: unknown): Promise<DataReply> => {
		const read = outputs.get(name);
		if (!validating || !read || !reply.ok) return reply;
		const value = await parsed(read.output, reply.value);
		const checked = value === NOT ? null : survives({ ...reply, value }, [value], input);
		if (!checked) return reply;
		validated.add(checked);
		return checked;
	};
	/** A write's reply, with its output and every read it returns validated, or as it came. */
	const checkWrite = async (name: string, reply: DataReply): Promise<DataReply> => {
		const write = writeContracts.get(name);
		if (!validating || !write || !reply.ok) return reply;
		const value = write.output ? await parsed(write.output, reply.value) : reply.value;
		if (value === NOT) return reply;
		// A write without an output schema passes its value on as it came, unchecked here.
		const values = write.output ? [value] : [];
		const refreshed = [];
		for (const item of reply.refreshed ?? []) {
			const read = outputs.get(item.name);
			const fresh = read ? await parsed(read.output, item.value) : NOT;
			if (fresh === NOT) return reply;
			values.push(fresh);
			refreshed.push({ ...item, value: fresh });
		}
		const checked = survives({ ...reply, value, refreshed }, values);
		if (!checked) return reply;
		validated.add(checked);
		return checked;
	};
	/** A feed's frame, with its event validated, or as it came. */
	const checkFrame = async (name: string, frame: FeedFrame): Promise<FeedFrame> => {
		const feed = feedContracts.get(name);
		if (!validating || !feed || !('event' in frame)) return frame;
		const event = await parsed(feed.event, frame.event);
		const checked = event === NOT ? null : survives({ ...frame, event }, [event]);
		if (!checked) return frame;
		validated.add(checked);
		return checked;
	};
	/**
	 * The writes a previous session journaled, each whose input validates here
	 * carrying it as `input`; whether any does.
	 */
	const checkRecovered = async (
		items: Array<Journaled & { order: [number, number] }>,
	): Promise<[unknown, boolean]> => {
		if (!validating) return [items, false];
		let any = false;
		const checked = [];
		for (const item of items) {
			const write = writeContracts.get(item.name);
			let input = write ? await parsed(write.input, item.raw) : NOT;
			if (!cloneable(input)) input = NOT;
			any ||= input !== NOT;
			checked.push(input === NOT ? item : { ...item, input });
		}
		return [checked, any];
	};
	const accountDatabase = fence === 'explicit' ? EXPLICIT_ACCOUNT_DATABASE : ACCOUNT_DATABASE;
	const accountChannel = fence === 'explicit' ? EXPLICIT_ACCOUNT_CHANNEL : ACCOUNT_CHANNEL;
	const persistOptions = (account: string, grant: number): PersistOptions => {
		const configured = options.persist!(account);
		return fence === 'explicit'
			? { ...configured, partition: `octane-data-explicit:${grant}:${configured.partition}` }
			: configured;
	};
	/** The replicas of the signed-in account. A replica of a retired one is never served again. */
	const replicas = new Set<OwnerPort>();
	const connections = new WeakMap<OwnerPort, Connection>();
	// Peers admitted but still handling the requests they sent while waiting.
	const joining = new Map<Connection, Interests | null>();
	let deferred = false;
	// An adapter may report closure from inside postMessage. Only that delivery can be ignored.
	function sendTo(port: OwnerPort | null, message: ToReplica | string): void {
		if (!port) return;
		const connection = connections.get(port);
		if (!connection?.port) return;
		try {
			port.postMessage(message);
		} catch (error) {
			if (connection.port) throw error;
		}
	}
	/** Reads in flight, by wire key, so equal reads share one request. */
	const reading = new Map<string, Promise<DataReply>>();
	const pendingTags = options.persist ? byTag<Asking>() : undefined;
	const upstreams = new Map<string, Upstream>();
	const asked = new WeakMap<Promise<DataReply>, Asking>();
	// A reconnect may replay an event with the same ID. Keep its original change
	// for a new listener, without invalidating the cache or a replacement twice.
	const history = new Map<string, Map<string, number>>();
	/** The requests that have not ended, where a replica letting go of one finds it. */
	const flying = new Set<Asking>();
	// Reserve zero for seeds and offers. A local publication starts at least
	// here, even if the tab has not yet heard about any owner changes.
	const initialPosition = 1;
	/** Order changes, read starts and bundled replies before asynchronous validation. */
	let lastTime = initialPosition;
	const stamp = () => (lastTime = Math.max(lastTime + 1, hostDateNow()));
	/** Receipts looked up, by wire key, so every tab settles a write by the same answer. */
	const receipts = new Map<string, Promise<DataReply>>();

	/** The tabs that read a message sent as JSON text. */
	const readsText = new WeakSet<OwnerPort>();
	/**
	 * Send `message` to each port it is given: as JSON text where JSON keeps it
	 * exactly and the tab reads text, written once for them all. A tab parses a
	 * large value's text faster than it takes a structured clone of its objects.
	 * `proven`: the caller knows JSON keeps it exactly.
	 */
	const sender = (message: ToReplica, proven = false) => {
		let text: string | false | undefined;
		return (port: OwnerPort) =>
			sendTo(
				port,
				(readsText.has(port) &&
					(text ??=
						(proven || known(message) || jsonExact(message, new Set())) &&
						JSON.stringify(message))) ||
					message,
			);
	};
	function notifyPeers(from: OwnerPort | null, message: ToReplica): void {
		const send = sender(message);
		for (const port of replicas) if (port !== from) send(port);
	}
	// A synchronous port can deliver another change during a broadcast. Finish telling
	// every peer and starting the write before processing changes received in reply.
	const broadcasts: Array<{ grant: Grant | null; send(): void }> = [];
	function inOrder(send: () => void): void {
		broadcasts.push({ grant: serving, send });
		if (broadcasts.length > 1) return;
		let failures: unknown[] | undefined;
		for (const next of broadcasts) {
			if (next.grant !== serving) continue;
			try {
				next.send();
			} catch (error) {
				// A failed delivery must not discard another tab's queued write.
				(failures ??= []).push(error);
			}
		}
		broadcasts.length = 0;
		if (failures?.length === 1) throw failures[0];
		if (failures) throw new AggregateError(failures, 'octane/data: delivery failed');
	}
	function others(from: OwnerPort | null, message: ToReplica): void {
		inOrder(() => notifyPeers(from, message));
	}
	/** Answer a replica, unless its account was retired since it asked. */
	const post = (port: OwnerPort | null, message: ToReplica) => {
		if (port && replicas.has(port)) sender(message)(port);
	};

	/** The contracts of the first build served; a tab of another build is refused. */
	let identity: string | undefined;
	const refused = new WeakSet<OwnerPort>();
	const refuse = (connection: Connection) => {
		if (!connection.port) return;
		refused.add(connection.port);
		sendTo(connection.port, REFUSED);
	};
	// Register every peer waiting on the same account decision before dispatching
	// its buffered writes. All of them must hear the write to follow its outcome.
	function register(connection: Connection): void {
		connection.grant = serving;
		if (!connection.port) return;
		if (connection.pending?.length) joining.set(connection, null);
		replicas.add(connection.port);
		watch(connection.port);
	}
	/** When each replica was last heard from; one silent too long has gone, and is dropped. */
	const heard = new Map<OwnerPort, number>();
	let sweeping: unknown;

	let changes = new TagChanges();
	const writing = new Set<{ started: number }>();
	let sleeping = new WeakMap<OwnerPort, number>();
	function watch(port: OwnerPort): void {
		heard.set(port, hostDateNow());
		sweeping ??= setHostTimeout(sweep, HEARTBEAT_MS);
	}
	function disconnect(port: OwnerPort): void {
		const connection = connections.get(port);
		if (!connection?.port) return;
		connection.port = null;
		connection.receive = null;
		if (connection.pending) {
			connection.pending = connection.pending.slice(connection.next).filter(keepAfterClose);
			connection.next = 0;
		}
		if (!connection.pending) releaseCopies(connection);
		finishJoining(connection);
		release(port);
	}
	function release(port: OwnerPort): void {
		replicas.delete(port);
		sleeping.delete(port);
		heard.delete(port);
		cancel(port);
		for (const upstream of upstreams.values()) {
			const id = upstream.members.get(port);
			if (id !== undefined) unsubscribe(port, id);
		}
		if (heard.size === 0) {
			clearHostTimeout(sweeping);
			sweeping = undefined;
		}
	}
	function sweep(): void {
		sweeping = undefined;
		for (const [port, at] of heard) {
			if (replicas.has(port) && hostDateNow() - at <= HEARTBEAT_MS * 3) continue;
			sleeping.set(port, lastTime);
			heard.delete(port);
			replicas.delete(port);
			// Its writes keep going; what it listened to stops, and connects again if it wakes.
			for (const upstream of upstreams.values()) {
				const id = upstream.members.get(port);
				if (id === undefined) continue;
				unsubscribe(port, id);
				sendTo(port, { t: 'end', id } satisfies ToReplica);
			}
		}
		if (heard.size > 0) sweeping = setHostTimeout(sweep, HEARTBEAT_MS);
	}

	/** The account being served, once its generation is recorded; `null` once retired. */
	let serving: Grant | null = fence ? null : { account: null, ready: Promise.resolve(0) };
	/** The generation this owner serves, and the newest any owner has announced. */
	let generation = 0;
	let announced = 0;
	/** An explicit owner never silently adopts a different grant after it was bound. */
	let bound: { readonly account: string | null; readonly generation: number } | null = null;
	const channel = fence ? new BroadcastChannel(accountChannel) : null;
	if (channel) {
		channel.onmessage = ({ data }) => {
			announced = Math.max(announced, data as number);
			if (generation > 0 && announced > generation) retireAll();
		};
	}

	/** The account's persistence, opened on first use; what each tab last asked to save. */
	let persistence: ReturnType<typeof createPersistence> | null = null;
	const saves = new Map<string, Saving | null>();
	/** A partial edit advances the saved version without making its base any fresher. */
	const newestSaved = new Map<
		string,
		{
			// A publish can replace a newer request without having seen its
			// changes. Keep excluding older requests, but restore only the
			// position the saved value itself can account for.
			floor: number;
			base: number;
			savedAt: number;
			revision: string;
			recent: Revision[] | undefined;
			stale: boolean;
		}
	>();
	// Limit earlier revisions across the account too. The last revision
	// stays with its key so an up-to-date tab can still save the next edit.
	const earlier = new Map<Revision, Revision[]>();
	function trim(recent: Revision[], keep: number) {
		while (recent.length > keep) earlier.delete(recent.shift()!);
	}
	function append(recent: Revision[], edit: string | number) {
		earlier.set(recent[recent.length - 1]!, recent);
		recent.push({ edit, revision: undefined, copies: undefined });
		trim(recent, RECENT_EDITS + 1);
		if (earlier.size > EARLIER_REVISIONS) {
			// Prune in batches to avoid restarting the iterator on every edit.
			for (const steps of earlier.values()) {
				earlier.delete(steps.shift()!);
				if (earlier.size <= (EARLIER_REVISIONS * 7) / 8) break;
			}
		}
	}
	function possiblyStale(saving: Saving): boolean {
		return changes.changed(
			saving.dynamic ? null : saving.stored.tags,
			saving.requestedAt ?? saving.after ?? 0,
		);
	}
	/** A tab can save an unchanged reply without copying it back. Keep up to
	 * KEPT replies per read until a tab saves one or all recipients let go.
	 * An older reply can be the only one any tab accepts. */
	const kept = new Map<string, Map<number, Copy>>();

	// Count only actual deliveries. A tab can reject a result another tab still needs.
	function offerCopy(connection: Connection, key: string, asking: Asking) {
		const { at, copy } = asking;
		if (!copy || !connection.port || !replicas.has(connection.port)) return false;
		const copies = (connection.copies ??= new Map());
		if (copies.has(at)) return false;
		if (!copy.users) {
			const held = kept.get(key);
			if (held && held.size >= KEPT) return false;
			if (held) held.set(at, copy);
			else kept.set(key, new Map([[at, copy]]));
		}
		copies.set(at, key);
		copy.users++;
		return true;
	}
	function releaseCopy(connection: Connection, at: number) {
		const copies = connection.copies;
		if (!copies) return;
		const key = copies.get(at);
		if (key === undefined) return;
		copies.delete(at);
		const held = kept.get(key);
		if (!held) return;
		const copy = held.get(at);
		if (!copy) return;
		copy.users--;
		if (copy.users) return;
		held.delete(at);
		if (!held.size) kept.delete(key);
	}
	function releaseCopies(connection: Connection) {
		if (connection.copies) for (const at of connection.copies.keys()) releaseCopy(connection, at);
	}

	/** Keys some tab restored or saved this session, which purging leaves alone. */
	const shown = new Set<string>();
	/** Only the first tab to ask recovers the journal, so each write is looked up once. */
	let recovering = false;
	/** Writes journaled through this owner and not yet settled, which are no tab's to recover. */
	const journaled = new Set<string>();
	function persistenceFor() {
		if (!persistence && serving && options.persist) {
			persistence = createPersistence(
				persistOptions(serving.account ?? '', generation),
				(key) => {
					if (!saves.has(key)) return undefined;
					const saving = saves.get(key);
					saves.delete(key);
					return saving;
				},
				(key) => shown.has(key),
				(saving, key) => !!newestSaved.get(key)?.stale || possiblyStale(saving),
			);
		}
		return persistence;
	}
	function persist(
		connection: Connection,
		{ id, op, args }: Extract<ToOwner, { t: 'persist' }>,
	): void {
		const answer = (value: unknown, validated = false) => {
			if (id)
				post(
					connection.port,
					validated ? { t: 'persisted', id, value, validated } : { t: 'persisted', id, value },
				);
		};
		if (fence === 'explicit' && op === 'clear') return answer(undefined);
		const p = persistenceFor();
		const key = args[0] as string;
		if (!p) return answer(nothing(op));
		if (op === 'save' || op === 'restore') shown.add(key);
		if (op === 'save') {
			let saving = args[1] as Saving | null;
			const at = saving?.requestedAt;
			if (at !== undefined) {
				connection.copies?.delete(at);
				const held = kept.get(key);
				if (args[2]) {
					// The tab validated the reply unchanged and sent no value. Unless it is still
					// kept, a save of it, or of a newer request's value, came first.
					if (!held?.has(at)) return;
					saving = { ...saving!, stored: { ...saving!.stored, value: held.get(at)!.value } };
				}
				if (held) {
					// This save supersedes every reply it is not older than.
					for (const waiting of held.keys()) if (waiting <= at) held.delete(waiting);
					if (held.size === 0) kept.delete(key);
				}
			}
			if (saving) {
				// Keep a replacement already saved, even if an older tab publishes or hydrates late.
				const newest = newestSaved.get(key);
				const base = at ?? saving.after ?? initialPosition;
				// A seed or offer has a load time but no owner position.
				// A matching change still takes priority over that clock.
				const { previous, edit } = saving;
				const savedAt = saving.stored.stale ? 0 : saving.stored.savedAt;
				const older =
					newest &&
					((base !== 0 && base < newest.floor) ||
						(!(base && newest.base) &&
							savedAt < newest.savedAt &&
							!changes.changed(saving.dynamic ? null : saving.stored.tags, 0)));
				if (newest && !base && previous === undefined && saving.stored.stale) return;
				// An older reply can carry a later edit. Check its predecessor
				// before deciding whether the saved copy is still fresh.
				if (older && !edit && (at !== undefined || !base)) return;
				const follows = newest && (base <= newest.floor || older) && previous !== undefined;
				let recent = follows ? newest.recent : undefined;
				let applied = 0;
				if (follows && previous !== newest.revision) {
					const match = appliedEdits(recent, connection, saving);
					if (match === 'duplicate') return;
					if (match === 'conflict') {
						// Keep the saved copy. If both changed independently,
						// the next reader must check before trusting it.
						if (edit) {
							p.invalidateKey(key, newest.stale);
							newest.stale = true;
						}
						return;
					}
					applied = match;
					// A later listener also marked this copy stale before applying
					// the same edits. Save it fresh under the existing revision.
					if (!edit || applied === edit.length) saving = { ...saving, revision: newest.revision };
				}
				if (newest && possiblyStale(saving) && !follows) {
					// Before admission, a publish on either side of the change can arrive
					// here last. Keep the confirmed value but require another read.
					if (at === undefined && saving.after === undefined) notifyChange(saving.stored.tags);
					// A newer custom selection can drop the changed name. Keep the result
					// for offline use, but the flush will mark it stale for the next reader.
					if (base <= newest.floor || changes.changed(saving.stored.tags, base)) return;
				}
				if (edit && previous && edit[edit.length - 1] !== 0) {
					recent ??= [{ edit: undefined, revision: previous, copies: undefined }];
					for (; applied < edit.length; applied++) append(recent, edit[applied]!);
					recent[recent.length - 1]!.revision = saving.revision!;
				} else if (edit) recent = undefined;
				if (newest?.recent && newest.recent !== recent) trim(newest.recent, 1);
				newestSaved.set(key, {
					floor: Math.max(newest?.floor ?? 0, base),
					base,
					savedAt,
					revision: saving.revision!,
					recent,
					stale: !!(follows && newest.stale),
				});
			}
			return (saves.set(key, saving), p.mark(key));
		}
		// A new tab restoring a value marked stale by a local change cannot join
		// a request that was already running when this mark arrived.
		if (op === 'invalidated')
			stopSharing(args[0] as readonly (string | null)[], args[1] as number | undefined);
		if (op === 'forget') {
			// Still reject late saves and recognize a tab holding the latest copy.
			const recent = newestSaved.get(key)?.recent;
			if (recent) trim(recent, 1);
		}
		if (op === 'journal') journaled.add((args[0] as { id: string }).id);
		if (op === 'unjournal') journaled.delete(key);
		if (op === 'recover') {
			if (recovering) return answer([]);
			recovering = true;
		}
		// Each operation is the persistence method of the same name.
		if (
			op === 'discard' &&
			typeof args[2] === 'number' &&
			(newestSaved.get(key)?.floor ?? 0) > args[2]
		)
			return;
		const result = (p as any)[op](...args) as Promise<unknown> | undefined;
		result?.then(
			async (value) => {
				if (op === 'restore') {
					let stored = value as Awaited<ReturnType<Persistence['restore']>>;
					if (!stored) return answer(undefined);
					const read = validating && outputs.get(key.slice(0, key.lastIndexOf('\nwire:')));
					const parsedValue = read ? await parsed(read.output, stored.value) : NOT;
					// Check the revision after validation. A newer save may still be queued.
					// Attach its order before checking the exact object we send.
					const saved = newestSaved.get(key);
					if (saved)
						stored =
							saved.revision === stored.revision
								? { ...stored, after: saved.base, stale: stored.stale || saved.stale }
								: { ...stored, after: 0, stale: true };
					const checked =
						parsedValue === NOT ? null : survives({ ...stored, value: parsedValue }, [parsedValue]);
					return answer(checked ?? stored, !!checked);
				}
				// A write in flight through this owner is its tab's to settle; only an earlier
				// owner's, such as a crashed worker's, are left for the recovering tab.
				if (op === 'recover')
					return answer(
						...(await checkRecovered(
							(value as Array<Journaled & { order: [number, number] }>).filter(
								({ id }) => !journaled.has(id),
							),
						)),
					);
				answer(value);
			},
			() => answer(nothing(op)),
		);
	}

	/** Every replica of the account hears it is retired, and nothing in flight reaches one. */
	function retireAll(): Promise<void> {
		// Signing out, or another account signing in, leaves nothing of this one on the device.
		const clearing = persistence?.clear() ?? Promise.resolve();
		clearing.catch(() => {});
		persistence = null;
		saves.clear();
		newestSaved.clear();
		earlier.clear();
		changes = new TagChanges();
		sleeping = new WeakMap();
		writing.clear();
		history.clear();
		kept.clear();
		shown.clear();
		journaled.clear();
		receipts.clear();
		recovering = false;
		serving = null;
		generation = 0;
		for (const upstream of upstreams.values()) upstream.abort.abort();
		upstreams.clear();
		reading.clear();
		pendingTags?.clear();
		for (const port of replicas) sendTo(port, RETIRED);
		replicas.clear();
		for (const port of heard.keys()) release(port);
		return clearing;
	}

	async function accountRecord(): Promise<
		{ account: string | null; generation: number; pending?: boolean } | undefined
	> {
		const opening = indexedDB.open(accountDatabase, 1);
		opening.onupgradeneeded = () => opening.result.createObjectStore('account');
		const database = await settled(opening);
		try {
			return await settled(database.transaction('account').objectStore('account').get(0));
		} finally {
			database.close();
		}
	}

	/** Explicit replicas can only join a grant already activated by trusted owner code. */
	async function admit(connection: Connection, account: string): Promise<void> {
		await activating;
		let record: Awaited<ReturnType<typeof accountRecord>>;
		try {
			record = await accountRecord();
		} catch {
			return sendTo(connection.port, RETIRED);
		}
		if (
			!record ||
			record.pending ||
			record.account !== account ||
			announced > record.generation ||
			(bound && (bound.account !== account || bound.generation !== record.generation))
		)
			return sendTo(connection.port, RETIRED);
		if (serving && (serving.account !== account || generation !== record.generation))
			await retireAll();
		if (announced > record.generation) return sendTo(connection.port, RETIRED);
		bound ??= { account, generation: record.generation };
		serving ??= { account, ready: Promise.resolve(record.generation) };
		generation = record.generation;
		register(connection);
	}

	/** Serve `port` as a replica of `account`, signing it in if another account is recorded. */
	function join(connection: Connection, account: string): Promise<void> {
		if (serving?.account !== account) {
			if (serving) retireAll();
			serving = { account, ready: decide(account) };
		}
		const current = serving;
		return current.ready.then(
			(recorded) => {
				if (serving === current) {
					generation = recorded;
					// Another account was signed in while this one was being recorded.
					if (announced > recorded) retireAll();
				}
				if (serving !== current) return sendTo(connection.port, RETIRED);
				register(connection);
			},
			() => {
				// The account could not be recorded: this tab keeps its own store, and the next tab
				// to connect tries again.
				if (serving === current) void retireAll();
				refuse(connection);
			},
		);
	}

	/** Sign the account out: recorded first, then announced, then every replica retired. */
	function signOut(): void {
		const current = serving;
		if (!current) return;
		void (fence ? decide(null, generation) : Promise.resolve(0)).then(() => {
			if (serving === current) retireAll();
		});
	}

	/**
	 * Record `account` as the origin's in one transaction, so two owners
	 * signing in at once take consecutive generations. Signing in the recorded
	 * account keeps its generation. Signing out (`null`) records only if
	 * `signedIn` is still the recorded generation, so a late sign-out never
	 * undoes a newer sign-in.
	 */
	async function decide(
		account: string | null,
		signedIn?: number,
		activate = false,
		previous?: (account: string | null) => void,
	): Promise<number> {
		const opening = indexedDB.open(accountDatabase, 1);
		opening.onupgradeneeded = () => opening.result.createObjectStore('account');
		const database = await settled(opening);
		try {
			const transaction = database.transaction('account', 'readwrite');
			const store = transaction.objectStore('account');
			const recorded = (await settled(store.get(0))) as
				{ account: string | null; generation: number } | undefined;
			previous?.(recorded?.account ?? null);
			let next = recorded?.generation ?? 0;
			const changed =
				activate ||
				(account === null ? recorded?.generation === signedIn : recorded?.account !== account);
			if (changed)
				store.put(
					activate
						? { account, generation: ++next, pending: true }
						: { account, generation: ++next },
					0,
				);
			await done(transaction);
			if (changed) channel!.postMessage(next);
			return next;
		} finally {
			database.close();
		}
	}

	async function finishActivation(account: string | null, signedIn: number): Promise<boolean> {
		const opening = indexedDB.open(accountDatabase, 1);
		const database = await settled(opening);
		try {
			const transaction = database.transaction('account', 'readwrite');
			const store = transaction.objectStore('account');
			const record = await settled(store.get(0));
			if (record?.account !== account || record.generation !== signedIn || !record.pending)
				return false;
			store.put({ account, generation: signedIn }, 0);
			await done(transaction);
			return true;
		} finally {
			database.close();
		}
	}

	// A window joining later may never hear the change. Check it before
	// joining a request and again before offering its reply to other windows.
	function changed(asking: Asking) {
		return changes.changed(asking.tags, asking.at);
	}

	// Compatible tabs can apply different effects for one write. Keep new tabs
	// from joining an older read. Its existing readers can check the deleted IDs.
	function markRemovals(from: Connection, write: string, at: number, id?: string) {
		const mark = (name: string | undefined) => {
			if (name === undefined) return;
			for (const asking of flying) {
				if (!asking.tags?.includes(name)) continue;
				const keys =
					id === undefined || name !== own ? true : rememberRemoval(asking.removed?.keys, name, id);
				asking.removed = { at, keys };
			}
		};
		const own = from.effects?.get(write);
		mark(own);
		for (const port of replicas) {
			const other = connections.get(port)!.effects?.get(write);
			if (other !== own) mark(other);
		}
	}

	function sharedRead(
		key: string,
		scope: string,
		{ receipt, fresh, expire }: Extract<ToOwner, { t: 'request' }>,
		port: OwnerPort | null,
	) {
		if (receipt) return receipts.get(key);
		if (fresh === true) return;
		const shared = reading.get(key);
		if (!shared) return;
		const pending = asked.get(shared)!;
		if (
			pending.scope !== scope ||
			pending.removed ||
			changed(pending) ||
			(port && pending.excluded?.has(port))
		)
			return;
		// Only this reader needs newer work. An earlier queued reader can still join.
		if (
			(expire !== undefined && hostDateNow() - pending.loadedAt >= expire) ||
			(typeof fresh === 'number' && pending.at < fresh)
		)
			return null;
		return shared;
	}

	// Compatible replicas can apply different effects. A tab with a bundled
	// read or record effect may need marks from feeds it never subscribed to.
	// Attach each mark to its first such reply and retain it only for write
	// checks. A waking tab needs at most the oldest outstanding write's marks.
	function writeSender(
		name: string,
		oldest: number,
		message: Extract<ToReplica, { t: 'reply' | 'outcome' }>,
	) {
		const send = sender(message);
		let latest = 0;
		let deliveries: Map<number, typeof send> | undefined;
		return (port: OwnerPort) => {
			const peer = connections.get(port)!;
			if (
				!message.reply?.ok ||
				message.started === undefined ||
				(!message.reply.refreshed?.length && peer.effects?.has(name) === false)
			)
				return send(port);
			const through = changes.latest;
			if (through <= message.started || through <= peer.feedsThrough) return send(port);
			// Reuse the encoded reply for peers missing the same marks. A
			// synchronous delivery can introduce another change between peers.
			if (through !== latest) {
				deliveries?.clear();
				latest = through;
			}
			const since = Math.max(oldest, peer.feedsThrough);
			let deliver = deliveries?.get(since);
			if (!deliver) {
				const crossed = changes.feedsSince(since);
				deliver = crossed ? sender({ ...message, crossed }) : send;
				(deliveries ??= new Map()).set(since, deliver);
			}
			deliver(port);
			peer.feedsThrough = Math.max(peer.feedsThrough, through);
		};
	}

	function request(
		from: Connection,
		message: Extract<ToOwner, { t: 'request' }>,
		indexedKey?: string,
	): void {
		const { id, request: payload, receipt, keep, scope } = message;
		const fail = (error: unknown) => post(from.port, { t: 'failed', id, error });
		if (payload.kind === 'write') {
			// A departed writer’s outcome still belongs to the replicas of its original account.
			const grant = serving;
			const op = payload.operationId!;
			const started = lastTime;
			inOrder(() => {
				const pending = { started };
				writing.add(pending);
				let sent: Promise<DataReply>;
				try {
					notifyPeers(from.port, { t: 'write', op, name: payload.name, raw: payload.input });
					// A port can sign in another account during delivery.
					if (serving !== grant) return;
					sent = transport(payload, new AbortController().signal);
				} catch (error) {
					// A queued write must report failure to its own tab.
					sent = Promise.reject(error);
				}
				sent
					.then(
						async (raw) => {
							// Stamp before validation, which can finish after a later change.
							if (serving !== grant) return;
							const received = raw.ok ? stamp() : undefined;
							if (received && flying.size)
								markRemovals(from, payload.name, received, message.removedId);
							const reply = await checkWrite(payload.name, raw);
							if (serving !== grant) return;
							const oldest = writing.values().next().value!.started;
							const result = {
								reply,
								validated: validated.has(reply),
								...(received === undefined ? {} : { started, at: received }),
							};
							inOrder(() => {
								if (from.port && replicas.has(from.port))
									writeSender(payload.name, oldest, { t: 'reply', id, ...result })(from.port);
								const send = writeSender(payload.name, oldest, {
									t: 'outcome',
									op,
									name: payload.name,
									...result,
								});
								for (const port of replicas)
									if (port !== from.port && serving === grant) send(port);
							});
						},
						(error) => {
							fail(error);
							if (serving === grant) others(from.port, { t: 'outcome', op, reply: null });
						},
					)
					.finally(() => writing.delete(pending));
			});
			return;
		}
		/** The key a tab saves the read under. */
		const cacheKey = indexedKey ?? entryKey(payload.name, payload.input);
		const key = requestKey(payload.kind, cacheKey);
		const selection = scopeKey(scope);
		let shared = sharedRead(key, selection, message, from.port);
		if (!shared) {
			const loadedAt = hostDateNow();
			const at = stamp();
			const asking: Asking = {
				key,
				scope: selection,
				excluded: undefined,
				removed: undefined,
				tags: receipt || payload.kind !== 'read' ? [] : scope && !scope.dynamic ? scope.tags : null,
				at,
				loadedAt,
				waiting: [],
				keep: false,
				copy: undefined,
				abort: new AbortController(),
				preview: null,
				previewing: Promise.resolve(),
			};
			const show = (value: unknown, validated: boolean) => {
				asking.preview = { value, validated };
				for (const [connection, member] of asking.waiting)
					post(connection.port, { t: 'preview', id: member, value, validated });
			};
			const read = outputs.get(payload.name);
			const started = (shared = Promise.resolve()
				.then(() => {
					if (asking.abort.signal.aborted) throw asking.abort.signal.reason;
					return transport(payload, asking.abort.signal, (raw) => {
						if (!validating || !read || payload.kind !== 'read') return show(raw, false);
						// Only an object can be marked as validated: the tab validates any other value itself.
						asking.previewing = asking.previewing
							.then(() => parsed(read.output, raw))
							.then((value) =>
								typeof value === 'object' && value !== null && survives(value, [value])
									? show(value, true)
									: show(raw, false),
							);
					});
				})
				.then((reply) => check(payload.name, reply, payload.input)));
			asked.set(started, asking);
			flying.add(asking);
			const previous = reading.get(key);
			if (previous) pendingTags?.remove(asked.get(previous)!);
			reading.set(key, started);
			pendingTags?.add(asking);
			const done = () => {
				flying.delete(asking);
				if (reading.get(key) === started) {
					reading.delete(key);
					pendingTags?.remove(asking);
				}
			};
			// A request no replica waits on is no longer one to join.
			asking.abort.signal.addEventListener('abort', done, { once: true });
			if (receipt) {
				receipts.set(key, started);
				// An answer that is not an outcome is asked for again; the oldest outcomes are forgotten.
				const forget = () => {
					if (receipts.get(key) === started) receipts.delete(key);
				};
				asking.abort.signal.addEventListener('abort', forget, { once: true });
				started.then((reply) => {
					if (!reply.ok) forget();
				}, forget);
				if (receipts.size > 256) receipts.delete(receipts.keys().next().value!);
			}
			if (payload.kind === 'read') {
				started.then(
					(reply) => {
						if (!reply.ok || asking.abort.signal.aborted) return;
						// A change can rule out a broadcast before a reader knows which
						// records the reply selects. Let that reader save or release it.
						if (
							asking.keep &&
							!receipt &&
							options.persist &&
							typeof reply.value === 'object' &&
							reply.value !== null &&
							(kept.get(cacheKey)?.size ?? 0) < KEPT &&
							(newestSaved.get(cacheKey)?.floor ?? 0) < at
						)
							asking.copy = { value: reply.value, users: 0 };
						if (reading.get(key) !== started || changed(asking)) return;
						// Every replica holding this read takes the value; the ones that asked already have it.
						const value: ToReplica = {
							t: 'value',
							loadedAt,
							scope: selection,
							name: payload.name,
							input: payload.input,
							value: reply.value,
							at,
							kept: !!asking.copy,
							validated: validated.has(reply),
						};
						// Written once for them all; `exactBeside` holds a reply this owner proved with the input.
						const send = asking.removed
							? sender({ ...value, removed: asking.removed })
							: sender(value, exactBeside.has(reply));
						for (const port of replicas)
							if (
								!asking.excluded?.has(port) &&
								!asking.waiting.some(([asker]) => asker.port === port)
							) {
								if (asking.copy) offerCopy(connections.get(port)!, cacheKey, asking);
								send(port);
							}
					},
					() => {},
				);
			}
			started.then(done, done);
		}
		const asking = asked.get(shared)!;
		const { at } = asking;
		asking.waiting.push([from, id]);
		asking.keep ||= !!keep;
		if (asking.preview) post(from.port, { t: 'preview', id, ...asking.preview });
		shared.then((reply) => {
			const result = {
				t: 'reply' as const,
				id,
				reply,
				at,
				// A cached journal receipt is immutable and can be read again at any age.
				loadedAt: receipt ? hostDateNow() : asking.loadedAt,
				kept: offerCopy(from, cacheKey, asking),
				validated: validated.has(reply),
			};
			post(from.port, asking.removed ? { ...result, removed: asking.removed } : result);
		}, fail);
	}

	// An adapter can close the last member from inside a live notification.
	// Keep the original transport if an admitted peer has already asked to join it.
	function queued(key: string, asking?: Asking): boolean {
		for (const [peer, indexed] of joining) {
			if (!peer.port || peer.grant !== serving) continue;
			const queue = peer.pending!;
			let index = indexed;
			if (!index) {
				index = { latest: new Map(), previous: [], keys: [] };
				for (let i = peer.next; i < queue.length; i++) indexInterest(index, queue[i]!, i);
				joining.set(peer, index);
			}
			for (
				let at = index.latest.get(key);
				at !== undefined && at >= peer.next;
				at = index.previous[at]
			) {
				// The request a queued read can join may have changed since it arrived.
				if (asking) {
					const message = queue[at]!;
					if (message.t !== 'request') break;
					const shared = sharedRead(asking.key, asking.scope, message, peer.port);
					if (shared === null) continue;
					if (!shared || asked.get(shared) !== asking) break;
				}
				deferred = true;
				return true;
			}
		}
		return false;
	}

	function stopRead(asking: Asking): void {
		if (asking.waiting.length) return;
		if (joining.size) {
			const key = scoped(asking.scope, asking.key);
			if (queued(key, asking) || queued(`receipt\n${key}`, asking)) return;
		}
		asking.abort.abort();
	}

	/** Release one request, or every request from a departing replica. */
	function cancel(port: OwnerPort, id?: number): void {
		const connection = connections.get(port);
		const matches = ([from, member]: readonly [Connection, number]) =>
			from === connection && (id === undefined || id === member);
		for (const asking of flying) {
			if (!asking.waiting.some(matches)) continue;
			// A preview may be iterating the old list when an adapter reports closure.
			asking.waiting = asking.waiting.filter((waiter) => !matches(waiter));
			stopRead(asking);
			if (id !== undefined) return;
		}
	}

	function stopSharing(tags: readonly (string | null)[], at?: number): void {
		if (!pendingTags || !reading.size || !tags.length) return;
		if (tags.includes(null)) {
			reading.clear();
			pendingTags.clear();
			return;
		}
		// An edit can finish validation after a newer read has already started.
		const stop = (tag: string | null) => {
			const matches = pendingTags.matching(tag);
			if (!matches) return;
			for (const asking of matches) {
				if (at !== undefined && asking.at > at) continue;
				reading.delete(asking.key);
				pendingTags.remove(asking);
			}
		};
		stop(null);
		for (const tag of tags) stop(tag);
	}

	function invalidate(tags: readonly string[], host = false): number {
		const at = stamp();
		changes.record(tags, at, host);
		const current = serving;
		const mark = () => {
			if (current !== serving) return;
			const cache = persistenceFor();
			if (!cache) return;
			cache.invalidated(tags);
		};
		// A legacy account can still fail admission. Never open its partition
		// before it is recorded, or the next account could inherit it.
		if (fence && !generation && current) void current.ready.then(mark, () => {});
		else mark();
		return at;
	}

	/** Identify tag-only events before any listener can ask for a replacement. */
	function feedChange(key: string, payload: FeedRequest, frame: FeedFrame, received: number) {
		if (!('event' in frame)) return;
		let tags: readonly string[] | undefined;
		if (validated.has(frame)) {
			try {
				tags = invalidatedTags(
					feedContracts.get(payload.name)!.changes(frame.event, payload.params),
				);
			} catch {
				// A tab can still apply the event or recover a gap when mapping fails here.
			}
		}
		if (tags) tags = [...tags];
		const seen = history.get(key);
		const previous = frame.id === undefined ? undefined : seen?.get(frame.id);
		if (previous !== undefined) return { tags, at: previous };
		// A tag change starts when we know its scope. A supplied value is already
		// as old as the frame that arrived before validation.
		const at = tags?.length ? invalidate(tags) : received;
		if (frame.id !== undefined) {
			const ids = seen ?? new Map<string, number>();
			ids.set(frame.id, at);
			if (ids.size > FEED_HISTORY) ids.delete(ids.keys().next().value!);
			if (!seen) history.set(key, ids);
			if (history.size > FEED_HISTORY) history.delete(history.keys().next().value!);
		}
		return { tags, at };
	}

	function subscribe(from: OwnerPort, id: number, payload: FeedRequest, indexedKey?: string): void {
		if (!listen) {
			sendTo(from, {
				t: 'end',
				id,
				error: new Error('octane/data: the owner has no `listen`'),
			} satisfies ToReplica);
			return;
		}
		const key = indexedKey ?? entryKey(payload.name, payload.params);
		let upstream = upstreams.get(key);
		if (upstream) {
			upstream.members.set(from, id);
			// A replica joining a live connection hears it is open, and where it stands. One that
			// stood elsewhere, such as a page whose server render read the feed's position, may
			// have missed events in between.
			const { cursor } = upstream;
			const gap = payload.cursor !== null && payload.cursor !== cursor;
			sendTo(from, {
				t: 'frame',
				id,
				frame: cursor === null ? { gap } : { cursor, gap },
			} satisfies ToReplica);
			return;
		}
		upstream = {
			members: new Map([[from, id]]),
			abort: new AbortController(),
			cursor: payload.cursor,
		};
		upstreams.set(key, upstream);
		const current = upstream;
		void (async () => {
			let error: unknown;
			try {
				for await (const raw of listen(payload, current.abort.signal)) {
					if (current.abort.signal.aborted) return;
					// Validated in order: the next frame waits for this one.
					const received = 'event' in raw ? stamp() : lastTime;
					const frame = await checkFrame(payload.name, raw);
					if (current.abort.signal.aborted) return;
					if (frame.cursor !== undefined) current.cursor = frame.cursor;
					const change = feedChange(key, payload, frame, received);
					const fields = {
						t: 'frame' as const,
						frame,
						validated: validated.has(frame),
						...(change?.tags && { tags: change.tags }),
						...(change && { at: change.at }),
					};
					// Every window gets the same frame beside its own numeric subscription ID.
					// A copied list of strings cannot share an object with the validated frame.
					let prefix: string | false | undefined;
					const encode = (id: number) => {
						if (!Number.isSafeInteger(id) || Object.is(id, -0)) return false;
						if (prefix === undefined) {
							const known =
								exact.has(frame) &&
								(!change?.tags || change.tags.every((tag) => typeof tag === 'string'));
							prefix =
								(known || jsonExact(fields, new Set())) && JSON.stringify(fields).slice(0, -1);
						}
						return prefix && prefix + ',"id":' + id + '}';
					};
					for (const [port, id] of current.members) {
						if (replicas.has(port))
							sendTo(port, (readsText.has(port) && encode(id)) || { ...fields, id });
					}
				}
			} catch (cause) {
				error = cause;
			}
			if (current.abort.signal.aborted) return;
			upstreams.delete(key);
			// Each replica's feed connects again, and the first to do so opens a new upstream.
			for (const [port, member] of current.members) post(port, { t: 'end', id: member, error });
		})();
	}

	function unsubscribe(from: OwnerPort, id: number): void {
		for (const [key, upstream] of upstreams) {
			if (upstream.members.get(from) !== id) continue;
			upstream.members.delete(from);
			stopFeed(key, upstream);
		}
	}

	function stopFeed(key: string, upstream: Upstream): void {
		if (upstream.members.size || (joining.size && queued(`listen\n${key}`))) return;
		upstreams.delete(key);
		upstream.abort.abort();
	}

	function keepAfterClose(message: ToOwner): boolean {
		if (message.t === 'request') return message.request.kind === 'write';
		if (message.t === 'persist')
			return message.op !== 'restore' && message.op !== 'recover' && message.op !== 'cursor';
		return message.t === 'retire' || message.t === 'settle' || message.t === 'offer';
	}

	function handle(connection: Connection, message: ToOwner, indexedKey?: string): void {
		const port = connection.port;
		if (port && refused.has(port)) return sendTo(port, REFUSED);
		if (!serving || connection.grant !== serving) return sendTo(port, RETIRED);
		if (port) heard.set(port, hostDateNow());
		if (message.t === 'request') request(connection, message, indexedKey);
		else if (message.t === 'persist') persist(connection, message);
		else if (message.t === 'retire') {
			if (fence === 'explicit') {
				connection.grant = null;
				releaseCopies(connection);
				if (port) release(port);
				sendTo(port, RETIRED);
			} else signOut();
		} else if (message.t === 'settle' || message.t === 'offer') {
			// A seed has no owner order. Never offer it over a known change.
			if (message.t === 'offer' && changes.changed(message.tags ?? null, 0)) return;
			others(port, message);
		} else if (!port) return;
		else if (message.t === 'unused') releaseCopy(connection, message.at);
		else if (message.t === 'exclude') {
			const pending = reading.get(message.key);
			const asking = pending && asked.get(pending);
			if (asking?.scope === message.scope) (asking.excluded ??= new WeakSet()).add(port);
		} else if (message.t === 'cancel') cancel(port, message.id);
		else if (message.t === 'listen') subscribe(port, message.id, message.request, indexedKey);
		else if (message.t === 'unlisten') unsubscribe(port, message.id);
		else if (message.t === 'ping') sendTo(port, { t: 'live' });
	}

	// A synchronous adapter can send another request from inside a queued reply.
	// Finish earlier requests before returning to that adapter.
	function drain(connection: Connection): void {
		try {
			while (connection.pending && connection.next < connection.pending.length) {
				const at = connection.next++;
				handle(connection, connection.pending[at]!, joining.get(connection)?.keys[at]);
			}
		} finally {
			connection.pending = null;
			if (!connection.port) releaseCopies(connection);
			finishJoining(connection);
		}
	}

	function finishJoining(connection: Connection): void {
		if (!joining.delete(connection)) return;
		if (!deferred) return;
		deferred = false;
		for (const asking of flying) stopRead(asking);
		for (const [key, upstream] of upstreams) stopFeed(key, upstream);
	}

	function ready(connection: Connection): void {
		try {
			if (connection.grant)
				sendTo(
					connection.port,
					connection.grant === serving
						? { t: 'live', at: lastTime, missed: changes.hostSince(0) }
						: RETIRED,
				);
		} finally {
			drain(connection);
		}
	}

	function greet(connection: Connection, message: Extract<ToOwner, { t: 'hello' }>): void {
		if (connection.greeted || !connection.port) return;
		connection.greeted = true;
		if (message.effects)
			connection.effects = new Map(
				message.effects.map((effect) =>
					typeof effect === 'string' ? [effect, undefined] : effect,
				),
			);
		if (message.text) readsText.add(connection.port);
		// The first build served decides which builds share this owner.
		if (identity === undefined) {
			identity = message.identity;
			validating = outputs.size > 0 && contractIdentity(options.contracts!) === identity;
		}
		if (message.identity !== identity) refuse(connection);
		else if (fence) {
			connection.pending = [];
			const admission =
				fence === 'explicit'
					? admit(connection, message.account!)
					: join(connection, message.account!);
			void admission.then(() => ready(connection));
		} else if (serving) {
			register(connection);
			ready(connection);
		}
	}

	function receive(connection: Connection, message: ToOwner): void {
		if (!connection.port) return;
		if (message.t === 'disconnect') return disconnect(connection.port);
		if (message.t === 'hello') return greet(connection, message);
		// Admitted requests must join shared work before another port can leave in the same turn.
		if (!connection.pending) {
			const port = connection.port;
			const since = sleeping.get(port);
			if (since === undefined) return handle(connection, message);
			sleeping.delete(port);
			replicas.add(port);
			watch(port);
			// A subscriber can close the port while hearing what it missed.
			// Queue the delivered message so closure keeps the same operations
			// and drain checks the current port and account before dispatch.
			connection.pending = [message];
			connection.next = 0;
			try {
				const tags = changes.hostSince(since);
				if (!tags || tags.size)
					sendTo(port, { t: 'invalidate', tags, at: lastTime } satisfies ToReplica);
			} finally {
				drain(connection);
			}
			return;
		}
		const at = connection.pending.push(message) - 1;
		if (connection.grant) {
			const index = joining.get(connection);
			if (index) indexInterest(index, message, at);
			drain(connection);
		}
	}

	function notifyChange(tags: readonly string[]) {
		if (!tags.length) return;
		if (!serving)
			throw new Error(
				'octane/data: invalidate needs an account. Wait for a replica to join or activate the account first.',
			);
		const at = invalidate(tags, true);
		const send = sender({ t: 'invalidate', tags, at });
		// A broken adapter must not leave the remaining replicas unaware of the change.
		let failure: { error: unknown } | undefined;
		for (const port of replicas) {
			try {
				send(port);
			} catch (error) {
				failure ??= { error };
			}
		}
		if (failure) throw failure.error;
	}

	let activating: Promise<void> = Promise.resolve();
	return {
		invalidate: (tags) => notifyChange([...tags]),
		activate(account) {
			if (fence !== 'explicit')
				return Promise.reject(new Error('octane/data: activate requires an explicit fence'));
			const activation = activating.then(async () => {
				let previous: string | null = null;
				const next = await decide(account, undefined, true, (value) => (previous = value));
				announced = Math.max(announced, next);
				try {
					const prior =
						serving?.account === previous && generation === next - 1 ? persistence : null;
					if (serving) await retireAll();
					if (previous && options.persist && !prior) {
						await createPersistence(
							persistOptions(previous, next - 1),
							() => undefined,
							() => false,
						).clear();
					}
					if (!(await finishActivation(account, next)) || announced > next)
						throw new DataRetiredError();
					bound = { account, generation: next };
					generation = next;
					serving = account === null ? null : { account, ready: Promise.resolve(next) };
				} catch (error) {
					await decide(null, next);
					throw error;
				}
			});
			activating = activation.catch(() => {});
			return activation;
		},
		disconnect,
		connect(port) {
			const existing = connections.get(port);
			if (existing) {
				if (existing.retryStart) {
					existing.port?.start?.();
					existing.retryStart = false;
				}
				return;
			}
			const connection: Connection = {
				port,
				receive: null,
				retryStart: false,
				copies: undefined,
				greeted: false,
				effects: undefined,
				feedsThrough: 0,
				grant: null,
				pending: null,
				next: 0,
			};
			connection.receive = ({ data }) => receive(connection, data as ToOwner);
			connections.set(port, connection);
			try {
				port.addEventListener('message', listenerFor(connection));
				port.start?.();
			} catch (error) {
				// A buffered start may have delivered requests. Keep their admission on retry.
				if (connection.greeted) connection.retryStart = true;
				else if (connection.port) {
					connection.port = null;
					connection.receive = null;
					connections.delete(port);
				}
				throw error;
			}
		},
	};
}

/** Any contract a replica's app uses: reads and views, writes, and feeds. */
type Contract = Read<any, any> | Write<any, any> | Feed<any, any>;

/**
 * Whether two builds can share an owner: the name, kind, `version` and output
 * schema shape of each contract they use, as the persistent cache compares a
 * saved value with its read. `octane/data/manifest` exports it as `identity`.
 */
export function contractIdentity(contracts: ReadonlyArray<Contract>): string {
	return contracts
		.map((contract) =>
			contract.kind === 'read'
				? `read ${contract.name} ${contract.version} ${shape(contract)}`
				: contract.kind === 'write'
					? `write ${contract.name} ${contract.version} ${contract.output ? `output ${schemaShape(contract.output)}` : 'none'}`
					: `feed ${contract.name} ${contract.version} ${schemaShape(contract.event)}`,
		)
		.sort()
		.join('\n');
}

/**
 * A store for one tab that shares the owner on `owner`, and shows what the
 * owner's other tabs do. It takes the options of a local store: where `owner`
 * is `null`, the owner refuses this build (another deploy's contracts), or it
 * is lost and cannot be reopened, the tab carries on as a local store with
 * them. `contracts` lists every read, write and feed the app uses, so the
 * owner can tell compatible builds apart and this tab can show the others'
 * writes.
 */
export function createReplica(
	owner: OwnerPort | null,
	options: DataStoreOptions & { readonly contracts: ReadonlyArray<Contract> },
): DataStore {
	const { contracts, ...local } = options;
	/** The owner's port, or `null` once this tab is a local store. */
	let port: OwnerPort | null = null;
	let next = 0;
	/** Requests the owner has not answered, so a new owner can be asked again. */
	const replies = new Map<
		number,
		{
			readonly request: DataRequest;
			readonly fresh: boolean | number;
			readonly entry: Entry | undefined;
			readonly signal: AbortSignal;
			readonly preview: ((value: unknown) => void) | undefined;
			resolve(reply: DataReply): void;
			reject(error: unknown): void;
		}
	>();
	const feeds = new Map<number, { push(frame: FeedFrame): void; end(error?: unknown): void }>();
	/** Other tabs' writes this tab shows and has not seen settle. */
	const followed = new Set<string>();
	const send = (message: ToOwner) => port?.postMessage(message);
	let position: number | undefined;
	// After eviction a repeat still needs its own request, unless the tab
	// is waiting for a replacement after a shared change.
	const askedFor = new Map<string, Repeat>();
	// A record edit should visit only repeats that still need this tag.
	const repeatTags = byTag<Repeat>();
	function dropRepeat(key: string, previous: Repeat) {
		askedFor.delete(key);
		repeatTags.remove(previous);
	}
	// A first attempt has satisfied no change yet. Keep the last confirmed
	// position through cancellation, including when the entry never held a value.
	function remember(entry: Entry, key: string, independent = false) {
		if (!port) return;
		const state = entry.owner!;
		const previous = askedFor.get(key);
		let after = previous?.after ?? 0;
		if (entry.hasBase) after = Math.max(after, entry.requestedAt ?? state.after ?? 0);
		if (independent) after = position ?? 0;
		const tags =
			!entry.hasBase && previous
				? previous.tags
				: entry.names.size
					? [...state.scope.tags, ...entry.names]
					: state.scope.tags;
		if (previous) dropRepeat(key, previous);
		else if (askedFor.size === 512) {
			const oldest = askedFor.keys().next().value!;
			dropRepeat(oldest, askedFor.get(oldest)!);
		}
		const repeat = { key: entry.key, after, tags, reload: state.reload };
		askedFor.set(key, repeat);
		if (repeat.reload !== true) repeatTags.add(repeat);
	}
	function due(previous: Repeat | undefined) {
		return previous && (previous.reload ?? inner.required(previous.tags, previous.after));
	}
	const receiptName = local.persist?.journal?.receipt.name;
	/** The reads whose values this tab saves as loaded; a view saves its rows, not its reply. */
	const saved = new Set<string>();
	if (local.persist) {
		for (const contract of contracts)
			if (contract.kind === 'read' && contract.persist && !('view' in contract))
				saved.add(contract.name);
	}
	/**
	 * Values the owner kept its own copy of, with when their request started: one
	 * still held unchanged when it is saved is not sent back.
	 */
	// A release can wait until the save batch without holding the reply.
	type Copy = { at: number | undefined };
	let kept = new WeakMap<object, Copy>();
	const unused = new Set<Copy>();
	function ownerKept(value: unknown, at: number) {
		if (typeof value !== 'object' || value === null) return;
		const copies = kept;
		const copy: Copy = { at };
		copies.set(value, copy);
		return () => {
			if (copies !== kept || copy.at === undefined || disposed) return;
			// A save queued by adoption gets first use of the copy.
			scheduleSave();
			unused.add(copy);
		};
	}
	/** Ask the owner to make `request`, and let go of it when `signal` aborts. */
	const ask = (
		request: DataRequest,
		fresh: boolean | number,
		signal: AbortSignal,
		preview?: (value: unknown) => void,
		entry?: Entry,
	) =>
		new Promise<DataReply>((resolve, reject) => {
			if (signal.aborted) return reject(signal.reason);
			const id = ++next;
			replies.set(id, {
				request,
				fresh,
				entry,
				signal,
				preview,
				resolve,
				reject,
			});
			signal.addEventListener(
				'abort',
				() => {
					// Unless it was answered, or asked again of another owner under a new ID.
					if (!replies.delete(id)) return;
					reject(signal.reason);
					try {
						send({ t: 'cancel', id });
					} catch (error) {
						// Retirement already clears this tab and retries sign-out.
						if (!store.retired) throw error;
					}
				},
				{ once: true },
			);
			const receipt = request.kind === 'read' && request.name === receiptName;
			const saves = request.kind === 'read' && saved.has(request.name);
			// A receipt is immutable for an operation. Recovery and a normal
			// read share its key even though only the normal read has a scope.
			send({
				t: 'request',
				id,
				request,
				fresh,
				scope: receipt ? undefined : entry?.owner?.scope,
				removedId:
					request.kind === 'write' && byName.get(request.name)?.effect?.kind === 'remove'
						? inner.operation(request.operationId!)?.entityId
						: undefined,
				expire: entry?.read.expire === Infinity ? undefined : entry?.read.expire,
				receipt,
				keep: saves,
			});
		});

	const transport = (
		request: DataRequest,
		signal: AbortSignal,
		preview?: (value: unknown) => void,
		entry?: Entry,
	) => {
		if (!port) {
			if (request.kind === 'read' && signal.aborted) throw signal.reason;
			return local.transport(request, signal, preview);
		}
		if (!entry) return ask(request, false, signal, preview);
		const state = entry.owner!;
		const key = repeatKey(entry);
		const previous = askedFor.get(key);
		if (signal.aborted) {
			if (!previous) remember(entry, key);
			throw signal.reason;
		}
		if (!entry.hasBase && !state.reload) state.reload = due(previous);
		const independent = inner.needsOwnRead(entry);
		const fresh =
			independent || (state.reload ?? (!!previous || (entry.hasBase && entry.baseSeq !== 0)));
		// A local request is independent until dispatch. Only a complete
		// replacement satisfies a shared change.
		if (independent) state.reload = undefined;
		remember(entry, key, independent);
		return ask(request, fresh, signal, preview, entry);
	};

	const viaOwner: Listener = (request, signal) => ({
		async *[Symbol.asyncIterator]() {
			const id = ++next;
			const queue: FeedFrame[] = [];
			let wake = () => {};
			let done = false;
			let failure: unknown;
			feeds.set(id, {
				push: (frame) => (queue.push(frame), wake()),
				end: (error) => ((done = true), (failure = error), wake()),
			});
			const stop = () => ((done = true), wake());
			signal.addEventListener('abort', stop, { once: true });
			send({ t: 'listen', id, request });
			try {
				while (true) {
					if (queue.length > 0) yield queue.shift()!;
					else if (done) {
						if (failure !== undefined) throw failure;
						return;
					} else await new Promise<void>((resolve) => (wake = resolve));
				}
			} finally {
				feeds.delete(id);
				signal.removeEventListener('abort', stop);
				send({ t: 'unlisten', id });
			}
		},
	});
	// The account's cache and journal belong to the owner: this tab forwards its persistence
	// calls there, and keeps its own only once it is a local store.
	let decide!: (shared: boolean) => void;
	const served = new Promise<boolean>((resolve) => (decide = resolve));
	const asked = new Map<
		number,
		{ readonly op: PersistOp; readonly args: readonly unknown[]; resolve(value: any): void }
	>();
	let own: Persistence | null = null;
	let disposed = false;
	let collect!: Parameters<PersistenceFactory>[0];
	let inUse!: Parameters<PersistenceFactory>[1];
	const ownPersistence = () => (own ??= createPersistence(local.persist!, collect, inUse));
	const persistAsk = (op: PersistOp, args: readonly unknown[]): Promise<any> =>
		served.then(() =>
			disposed
				? nothing(op)
				: port
					? new Promise((resolve) => {
							const id = ++next;
							asked.set(id, { op, args, resolve });
							send({ t: 'persist', id, op, args });
						})
					: (ownPersistence() as any)[op](...args),
		);
	// Disposal can run before the admission promise delivers a queued stale mark.
	// Drain these notifications before the final values and cursors on that port.
	const notifications = new Set<() => void>();
	function persistTell(op: PersistOp, args: readonly unknown[]) {
		const deliver = () => {
			if (!notifications.delete(deliver) || disposed) return;
			if (port) send({ t: 'persist', id: 0, op, args });
			else (ownPersistence() as any)[op](...args);
		};
		notifications.add(deliver);
		void served.then(deliver);
	}
	const marked = new Set<string>();
	const cursors = new Map<string, string>();
	let scheduled = false;
	function scheduleSave() {
		if (scheduled) return;
		scheduled = true;
		void served.then(() => postHostTask(flush));
	}
	function dropPending() {
		notifications.clear();
		marked.clear();
		released.clear();
		cursors.clear();
		unused.clear();
	}
	/** Send what changed once per host task, as a local store saves once per task. */
	const flush = () => {
		scheduled = false;
		for (const deliver of notifications) deliver();
		if (disposed) return dropPending();
		const keys = [...marked];
		const positions = [...cursors];
		marked.clear();
		cursors.clear();
		for (const key of keys) {
			if (!port) {
				ownPersistence().mark(key);
				continue;
			}
			const saving = collect(key);
			if (saving === undefined) continue;
			const value = saving?.stored.value;
			const copy = typeof value === 'object' && value !== null ? kept.get(value) : undefined;
			if (copy?.at === undefined || copy.at !== saving!.requestedAt) {
				send({ t: 'persist', id: 0, op: 'save', args: [key, saving] });
				continue;
			}
			// The owner kept this very value: say it validated, in place of cloning it back.
			copy.at = undefined;
			const unchanged = { ...saving, stored: { ...saving!.stored, value: undefined } };
			send({ t: 'persist', id: 0, op: 'save', args: [key, unchanged, true] });
		}
		for (const copy of unused) {
			if (copy.at !== undefined) send({ t: 'unused', at: copy.at });
			copy.at = undefined;
		}
		unused.clear();
		// Never let a durable cursor pass the values from the same batch.
		for (const [key, cursor] of positions) {
			if (port) send({ t: 'persist', id: 0, op: 'keepCursor', args: [key, cursor] });
			else ownPersistence().keepCursor(key, cursor);
		}
	};
	/** Marked values collected before their reads were evicted, for the next flush. */
	const released = new Map<string, ReturnType<Parameters<PersistenceFactory>[0]>>();
	const forwarded: PersistenceFactory = (collectSaving, keyInUse) => {
		collect = (key) => {
			if (!released.has(key)) return collectSaving(key);
			const saving = released.get(key);
			released.delete(key);
			return saving;
		};
		inUse = keyInUse;
		return {
			restore: (key, read) => persistAsk('restore', [key, read]),
			mark(key) {
				if (disposed) return;
				scheduleSave();
				marked.add(key);
				released.delete(key);
			},
			release(key) {
				if (marked.has(key)) released.set(key, collectSaving(key));
			},
			discard: (key, revision, before) => persistTell('discard', [key, revision, before]),
			journal: (write) => persistAsk('journal', [write]),
			unjournal: (id) => persistTell('unjournal', [id]),
			recover: () => persistAsk('recover', []),
			invalidated: (tags, at) => persistTell('invalidated', [tags, at]),
			cursor: (key) => persistAsk('cursor', [key]),
			keepCursor(key, cursor) {
				if (disposed) return;
				scheduleSave();
				cursors.set(key, cursor);
			},
			forget: (key) => persistAsk('forget', [key]),
			dispose: () => own?.dispose() ?? Promise.resolve(),
			clear: () => persistAsk('clear', []),
		};
	};

	const listen = local.listen;
	const store = createStore(
		{
			...local,
			listen: listen && ((request, signal) => (port ? viaOwner : listen)(request, signal)),
		},
		{
			TagChanges,
			persist: forwarded,
			transport,
			reopen(entry) {
				if (askedFor.size) entry.owner!.reload = due(askedFor.get(repeatKey(entry)));
			},
			invalidate(tags, at) {
				if (!tags) {
					for (const previous of askedFor.values()) previous.reload = true;
					repeatTags.clear();
					return;
				}
				for (const tag of tags) {
					const matches = repeatTags.matching(tag);
					if (!matches) continue;
					for (const previous of matches) {
						if (at !== undefined) {
							const change = due(previous);
							if (previous.after > at || (typeof change === 'number' && change > at)) continue;
						}
						previous.reload = true;
						repeatTags.remove(previous);
					}
				}
			},
			forget(key) {
				for (const previous of askedFor.values()) if (previous.key === key) previous.reload = true;
			},
			evict(entry) {
				if (!port || (!entry.owner!.reload && !entry.hasBase)) return;
				const key = repeatKey(entry);
				if (inner.needsOwnRead(entry)) entry.owner!.reload = true;
				remember(entry, key);
				if (entry.owner!.reload === true)
					send({
						t: 'exclude',
						key: requestKey('read', entryWireKey(entry)),
						scope: scopeKey(entry.owner!.scope),
					});
			},
			position: () => position,
		},
	);
	const inner = internals.get(store)!;
	inner.onSettle((op, confirmed, value) => send({ t: 'settle', op, confirmed, value }));

	// Retiring signs the account out in every tab. Until the owner confirms it, ask again:
	// a sign-out must not be lost to a busy or restarting owner.
	const retireHere = store.retire;
	const disposeHere = store.dispose;
	let asking: unknown;
	const signOut = () => {
		if (!port) return;
		const retry = asking !== undefined;
		try {
			// An immediate reply can cancel the retry. A failed delivery still needs it.
			asking = setHostTimeout(signOut, SIGN_OUT_RETRY_MS);
			send({ t: 'retire' });
		} catch (delivery) {
			// Only the first attempt has a caller to notify and a tab to clear.
			if (retry) return;
			try {
				void retireHere();
			} catch (cleanup) {
				throw new AggregateError([delivery, cleanup], 'octane/data: retirement failed');
			}
			throw delivery;
		}
	};
	// The account can outlive this tab. Send pending changes first, but
	// still run the normal shutdown and its retries when a send fails.
	function afterFlush(close: () => Promise<void>): Promise<void> {
		if (!store.retired) {
			try {
				flush();
			} catch (save) {
				// A scheduled flush must not advance the cursor past the failed save.
				dropPending();
				try {
					void close().catch(() => {});
				} catch (cleanup) {
					throw new AggregateError([save, cleanup], 'octane/data: could not close replica');
				}
				throw save;
			}
		}
		return close();
	}
	store.retire = () =>
		afterFlush(() => {
			// Send before notifying subscribers: one may close the tab as soon as it retires.
			if (!store.retired && asking === undefined) signOut();
			return retireHere();
		});
	store.dispose = () =>
		afterFlush(() => {
			if (store.retired) return disposeHere();
			disposed = true;
			send({ t: 'disconnect' });
			clearHostTimeout(asking);
			clearHostTimeout(beat);
			port?.close?.();
			port = null;
			decide(false);
			for (const pending of replies.values()) pending.reject(new DataRetiredError());
			replies.clear();
			for (const call of asked.values()) call.resolve(nothing(call.op));
			asked.clear();
			for (const feed of feeds.values()) feed.end();
			return disposeHere();
		});

	/**
	 * Stop waiting on the owner's port: a write already sent to it may have
	 * been made, so it is uncertain, never sent again; every other request is
	 * asked again, of `again`. Each feed connects again, through whatever serves
	 * this tab now.
	 */
	function abandon(again: typeof ask, refused: boolean) {
		const pending = [...replies.values()];
		replies.clear();
		for (const item of pending) {
			if (item.request.kind === 'write' && !refused) item.reject(new Error(LOST));
			else
				again(item.request, item.fresh, item.signal, item.preview, item.entry).then(
					item.resolve,
					item.reject,
				);
		}
		for (const feed of feeds.values()) feed.end(new Error(LOST));
		// Persistence calls are asked again of whatever serves this tab now.
		const persisting = [...asked.values()];
		asked.clear();
		for (const call of persisting) void persistAsk(call.op, call.args).then(call.resolve);
		// Another tab's write in flight may still settle; its tab settles it once it knows.
		for (const op of followed) {
			const operation = inner.operation(op);
			if (operation?.status === 'pending') operation.status = 'uncertain';
		}
	}

	/** Carry on as a local store: the owner refused this build, or is gone for good. */
	function becomeLocal(refused: boolean) {
		position = undefined;
		inner.resetOwner();
		askedFor.clear();
		repeatTags.clear();
		port = null;
		decide(false);
		clearHostTimeout(beat);
		inner.fence(false);
		abandon((request, _, signal, preview) => local.transport(request, signal, preview), refused);
	}

	/** The account was signed out, or another signed in: nothing more is shown. */
	function retired() {
		disposed = true;
		marked.clear();
		cursors.clear();
		clearHostTimeout(asking);
		clearHostTimeout(beat);
		port = null;
		decide(false);
		void disposeHere();
		for (const pending of replies.values()) pending.reject(new DataRetiredError());
		replies.clear();
		for (const call of asked.values()) call.resolve(nothing(call.op));
		asked.clear();
		for (const feed of feeds.values()) feed.end();
	}

	/**
	 * The owner stopped answering: its worker may have crashed. Show nothing
	 * until a new owner confirms the account, and ask it what the old one did
	 * not answer. Once it does, settle each write left uncertain by its receipt.
	 */
	let reconnecting = false;
	function lost() {
		const reopened = port && opened.get(port)?.reopen();
		if (!reopened) return becomeLocal(false);
		inner.fence(true);
		reconnecting = true;
		inner.resetOwner();
		askedFor.clear();
		repeatTags.clear();
		connect(reopened);
		abandon(ask, false);
	}

	// Each side checks the other is still there. A tab whose last three pings went unanswered
	// has lost its owner, however long the browser throttled its timers between them; an owner
	// that hears nothing from a tab drops it.
	let unanswered = 0;
	let beat: unknown;
	const heartbeat = () => {
		if (!port || store.retired) return;
		if (unanswered >= 3) lost();
		if (!port) return;
		unanswered++;
		beat = setHostTimeout(heartbeat, HEARTBEAT_MS);
		send({ t: 'ping' });
	};

	// A tab frozen in the background may have missed a sign-out: it shows nothing it held
	// until the owner says the account is still signed in.
	if (typeof document !== 'undefined') {
		const listening = { signal: inner.retired };
		document.addEventListener(
			'freeze',
			() => {
				if (!port) return;
				inner.fence(true);
				clearHostTimeout(beat);
			},
			listening,
		);
		document.addEventListener(
			'resume',
			() => {
				if (!port) return;
				clearHostTimeout(beat);
				unanswered = 0;
				heartbeat();
			},
			listening,
		);
	}
	const byName = new Map<string, Write<any, any>>();
	for (const contract of contracts)
		if (contract.kind === 'write') byName.set(contract.name, contract);
	const identity = contractIdentity(contracts);

	/** Show another replica's write, once its input validates here. */
	async function follow(op: string, name: string, raw: unknown) {
		const write = byName.get(name);
		if (!write || store.retired) return;
		const input = await parse(write.input, raw);
		if (store.retired) return;
		followed.add(op);
		inner.follow(inner.operationFor(op, write, input, raw, 'pending'));
	}
	/** Followed writes in order, so an outcome never overtakes its write. */
	let following: Promise<unknown> = Promise.resolve();
	const inOrder = (step: () => unknown) => {
		following = following.then(step).catch(() => {});
	};

	/** Settle another replica's write the way it settled. */
	async function outcome(op: string, reply: DataReply | null, receivedAt: number, name?: string) {
		followed.delete(op);
		const operation = inner.operation(op);
		if (store.retired) return;
		if (!operation) {
			// A tab can join after the write was announced and already be validating
			// an older view. Catch it up even though it had no optimistic edit.
			const effect = name && byName.get(name)?.effect;
			const at = reply?.ok && requestTimes.get(reply)?.at;
			if (effect && effect.kind === 'remove' && at)
				inner.invalidateFromOwner([effect.entity.name], at);
			return;
		}
		if (reply === null) {
			operation.status = 'uncertain';
		} else if (!reply.ok) {
			inner.remove(operation);
		} else {
			const { write } = operation;
			let output: unknown;
			try {
				output =
					write.output && !ownerValidated(reply)
						? await parse(write.output, reply.value)
						: reply.value;
			} catch {
				output = undefined;
			}
			if (!store.retired) inner.confirm(operation, reply, output, receivedAt);
		}
	}

	/** Offer the others what this tab holds for `entry`. */
	const offer = (entry: Entry) => {
		const held = inner.held(entry);
		if (held)
			send({
				t: 'offer',
				scope: scopeKey(entry.owner?.scope),
				tags: entry.owner!.scope.dynamic ? null : entry.owner!.scope.tags,
				...held,
				validated: cloneable(held.value),
			});
	};
	inner.onSeed((entry) => {
		remember(entry, repeatKey(entry));
		offer(entry);
	});

	/**
	 * Take a value another replica holds, if it loaded later than the one held
	 * here; offer this one back if it loaded later.
	 */
	async function offered({ name, input, value, at, validated, scope }: Offer) {
		const source = port;
		const entry = inner.wireEntry(entryKey(name, input), scope);
		if (!entry) return;
		// Check again after either wait. A newer answer may now be ours to offer back.
		for (;;) {
			if (store.retired || source !== port || inner.entries.get(entry.key) !== entry) return;
			if (!canReceiveValue(entry, at)) {
				await finished(entry.inflight);
				continue;
			}
			if (entry.stale || (!entry.hasBase && !entry.inflight)) return;
			if (at < entry.fetchedAt) return offer(entry);
			if (at === entry.fetchedAt) return;
			if (validated) break;
			try {
				value = await parse(entry.read.output, value);
			} catch {
				return;
			}
			validated = true;
		}
		if (inner.changedAt(entry, value, 0)) return;
		const reload = new Set<Entry>();
		inner.rebase(entry, value, false, reload, Math.max(0, hostDateNow() - at));
		inner.finish(reload, [entry], entry.names);
	}

	/**
	 * Take a value another replica loaded, for a read held here and not loading,
	 * unless what is held was read by a request that started later.
	 */
	async function value(
		name: string,
		input: unknown,
		raw: unknown,
		requestedAt?: number,
		validated?: boolean,
		scope?: string,
		loadedAt?: number,
		removed?: RequestOrder['removed'],
	) {
		const source = port;
		const at = loadedAt ?? requestedAt ?? hostDateNow();
		const entry = inner.wireEntry(entryKey(name, input), scope);
		if (!entry || !canReceiveValue(entry, at) || store.retired) return;
		const older = () =>
			entry.owner!.removedAt > (removed?.at ?? requestedAt ?? 0) ||
			inner.needsOwnRead(entry) ||
			(entry.read.expire !== Infinity && hostDateNow() - at >= entry.read.expire) ||
			(entry.hasBase &&
				(requestedAt !== undefined && entry.requestedAt !== undefined
					? requestedAt < entry.requestedAt
					: at < entry.fetchedAt));
		if (older()) return;
		let parsed: unknown = raw;
		const since = requestedAt ?? position ?? 0;
		if (!validated) {
			try {
				parsed = await parse(entry.read.output, raw);
			} catch {
				return;
			}
		}
		// Another value or offer may have landed while this one was validated.
		if (
			store.retired ||
			source !== port ||
			!canReceiveValue(entry, at) ||
			inner.entries.get(entry.key) !== entry ||
			older() ||
			(removed && needsRecheck(entry, parsed, removed.keys)) ||
			inner.changedAt(entry, parsed, since)
		)
			return;
		const reload = new Set<Entry>();
		inner.rebase(entry, parsed, false, reload, Math.max(0, hostDateNow() - at), requestedAt);
		inner.finish(reload, [entry], entry.names);
	}

	/** Use `next` as this tab's owner: introduce the tab, and hear only that owner from now on. */
	function connect(next: OwnerPort) {
		let writeChanges: TagChanges | undefined;
		function rememberOrder(message: Extract<ToReplica, { t: 'reply' | 'outcome' }>) {
			if (!message.reply || message.at === undefined) return;
			if (message.crossed) (writeChanges ??= new TagChanges()).applyFeeds(message.crossed);
			requestTimes.set(
				message.reply,
				message.started !== undefined && writeChanges
					? { at: message.at, started: message.started, writeChanges }
					: message,
			);
		}
		port = next;
		position = undefined;
		unanswered = 0;
		opened.get(next)?.failed(() => port === next && becomeLocal(true));
		// What an earlier owner kept went with it.
		kept = new WeakMap();
		unused.clear();
		next.addEventListener('message', ({ data }) => {
			if (port !== next) return;
			unanswered = 0;
			const message = (typeof data === 'string' ? JSON.parse(data) : data) as ToReplica;
			const at = message.t !== 'offer' && 'at' in message ? message.at : undefined;
			if (at !== undefined) position = Math.max(position ?? 0, at);
			switch (message.t) {
				case 'invalidate':
					if (!store.retired) inner.invalidateFromOwner(message.tags, message.at);
					break;
				case 'live':
					if (message.missed !== undefined && !store.retired)
						inner.invalidateFromOwner(message.missed, message.at ?? 0, !reconnecting);
					decide(true);
					inner.fence(false);
					if (reconnecting) {
						reconnecting = false;
						inner.resettle();
					}
					break;
				case 'persisted':
					if (message.validated) trust(message.value);
					asked.get(message.id)?.resolve(message.value);
					asked.delete(message.id);
					break;
				case 'retired':
					retired();
					break;
				case 'refused':
					becomeLocal(true);
					break;
				case 'reply':
				case 'failed': {
					const pending = replies.get(message.id);
					replies.delete(message.id);
					if (message.t === 'reply') {
						if (message.validated) trust(message.reply);
						const release =
							message.kept && message.reply.ok
								? ownerKept(message.reply.value, message.at!)
								: undefined;
						if (release && pending) {
							// The copy belongs to this attempt. A replacement can stay pending.
							pending.signal.addEventListener('abort', release, { once: true });
							requestTimes.set(message.reply, { ...message, release });
						} else {
							release?.();
							rememberOrder(message);
						}
						pending?.resolve(message.reply);
					} else pending?.reject(message.error);
					break;
				}
				case 'preview':
					if (message.validated) trust(message.value);
					replies.get(message.id)?.preview?.(message.value);
					break;
				case 'frame':
					if (message.at !== undefined)
						sharedFrames.set(message.frame, { at: message.at, tags: message.tags });
					if (message.validated) trust(message.frame);
					feeds.get(message.id)?.push(message.frame);
					break;
				case 'end':
					feeds.get(message.id)?.end(message.error);
					break;
				case 'value': {
					const done = value(
						message.name,
						message.input,
						message.value,
						message.at,
						message.validated,
						message.scope,
						message.loadedAt,
						message.removed,
					);
					if (message.kept) {
						const release = ownerKept(message.value, message.at!);
						void done.then(release, release);
					}
					break;
				}
				case 'offer':
					void offered(message);
					break;
				case 'write':
					inOrder(() => follow(message.op, message.name, message.raw));
					break;
				case 'outcome': {
					const receivedAt = hostDateNow();
					rememberOrder(message);
					if (message.validated) trust(message.reply);
					inOrder(() => outcome(message.op, message.reply, receivedAt, message.name));
					break;
				}
				case 'settle':
					inOrder(() => {
						followed.delete(message.op);
						const operation = inner.operation(message.op);
						if (operation?.status === 'uncertain' && !store.retired) {
							inner.settleOperation(operation, message.confirmed, message.value);
						}
					});
					break;
			}
		});
		next.start?.();
		next.postMessage({
			t: 'hello',
			effects: [...byName.values()]
				.filter((write) => write.effect)
				.map(({ name, effect }) =>
					effect?.kind === 'remove' ? ([name, effect.entity.name] as const) : name,
				),
			account: opened.get(next)?.account,
			identity,
			text: true,
		} satisfies ToOwner);
	}

	if (owner) {
		connect(owner);
		beat = setHostTimeout(heartbeat, HEARTBEAT_MS);
	} else {
		// No owner to share: this tab is a local store from the start.
		decide(false);
	}
	return store;
}

/**
 * sharedOwner includes this version in the worker name. Bump it whenever
 * either side needs a message or field that an older peer can omit or ignore.
 */
const PROTOCOL = 13;
const RETIRED: ToReplica = { t: 'retired' };
/** What a persistence call answers when there is nothing: no entries to recover, no cursor, no value. */
const nothing = (op: PersistOp) => (op === 'recover' ? [] : op === 'cursor' ? null : undefined);
/** The persistence calls a replica forwards, by method name; `save` carries what `mark` would collect. */
type PersistOp =
	| 'restore'
	| 'save'
	| 'discard'
	| 'journal'
	| 'unjournal'
	| 'recover'
	| 'invalidated'
	| 'cursor'
	| 'keepCursor'
	| 'forget'
	| 'clear';
const REFUSED: ToReplica = { t: 'refused' };
/** How often a tab and its owner check on each other; three silent intervals means gone. */
const HEARTBEAT_MS = 5_000;
const LOST = 'octane/data: the connection to the shared owner was lost';
/**
 * What `sharedOwner` knows of each port it opened: the account, how to open
 * another, and how to hear that its worker could not load.
 */
const opened = new WeakMap<
	OwnerPort,
	{ account: string; reopen(): OwnerPort | null; failed(then: () => void): void }
>();
/** How long a tab waits for its owner to confirm a sign-out before asking again. */
const SIGN_OUT_RETRY_MS = 5_000;
/** Where fencing owners record the origin's account, and announce a new one. */
const ACCOUNT_DATABASE = 'octane-data-account';
const ACCOUNT_CHANNEL = 'octane-data:account';
const EXPLICIT_ACCOUNT_DATABASE = 'octane-data-account-explicit';
const EXPLICIT_ACCOUNT_CHANNEL = 'octane-data:account-explicit';

/**
 * Connect to the owner every tab sharing `name` uses, such as the account's
 * partition, through the data worker the build plugins emit. Pass the port to
 * `createReplica`. Where SharedWorker is missing or cannot start, the page
 * runs the worker as a dedicated Worker of its own instead, which its
 * replicas of `name` share, so the owner's work stays off the page's thread
 * but is not shared with other tabs. Returns `null` where neither can start,
 * and `createReplica` then makes the tab a local store, as it does once a
 * worker that failed to load reports it.
 */
export function sharedOwner(name: string, url: string | URL = DATA_WORKER_PATH): OwnerPort | null {
	const options = { type: 'module', name: `octane-data:${PROTOCOL}:${name}` } as const;
	let port: MessagePort | null = null;
	let worker: SharedWorker | Worker;
	try {
		if (typeof SharedWorker === 'function') port = (worker = new SharedWorker(url, options)).port;
	} catch {}
	const key = `${url}\n${options.name}`;
	if (!port) {
		if (typeof Worker !== 'function') return null;
		try {
			worker = dedicated.get(key) ?? new Worker(url, options);
		} catch {
			return null;
		}
		dedicated.set(key, worker);
		const channel = new MessageChannel();
		worker.postMessage(null, [channel.port2]);
		port = channel.port1;
	}
	// One that cannot load, unlike an error it throws, serves nobody: its tabs carry on alone.
	let unloadable = false;
	let tell = () => {};
	worker!.addEventListener('error', (event) => {
		if (typeof ErrorEvent === 'function' && event instanceof ErrorEvent) return;
		if (dedicated.get(key) === worker) dedicated.delete(key);
		unloadable = true;
		tell();
	});
	const reopen = () => {
		// A dedicated worker that stopped answering is replaced, once, for every replica it served.
		if (dedicated.get(key) === worker) {
			dedicated.delete(key);
			(worker as Worker).terminate();
		}
		return sharedOwner(name, url);
	};
	opened.set(port, {
		account: name,
		reopen,
		failed: (then) => (unloadable ? then() : (tell = then)),
	});
	return port;
}

/** What an owner's validation gives where the tab must validate instead. */
const NOT: unique symbol = Symbol('not validated');
/**
 * The most replies to one read the owner keeps while they wait for a tab's
 * save: an older one, and the newer one a refresh brings before the older is saved.
 */
const KEPT = 2;
const EARLIER_REVISIONS = 1024;
/** Adopt `value`, which the owner validated with this build's schemas, as it came. */
const trust = (value: unknown) => {
	if (typeof value === 'object' && value !== null) validatedReplies.add(value);
};

/**
 * How many objects, and how deep, `cloneable` walks without tracking which it
 * has seen. Tracking costs most of the walk, and only a value that shares or
 * cycles needs it: a cycle runs past the depth, and enough sharing to matter
 * past the count.
 */
const QUICK_OBJECTS = 1 << 20;
const QUICK_DEPTH = 256;
/** Thrown when an untracked walk passes either limit, to start it over tracking. */
const TRACK = {};
let quickLeft = 0;

/**
 * Whether a structured clone of `value` equals it: plain data, with nothing a
 * clone would drop or turn into a plain object, such as a class instance.
 */
function cloneable(value: unknown): boolean {
	quickLeft = QUICK_OBJECTS;
	try {
		return walk(value, undefined, 0);
	} catch (error) {
		if (error !== TRACK) throw error;
		return walk(value, new Set(), 0);
	}
}

function walk(value: unknown, seen: Set<object> | undefined, depth: number): boolean {
	if (typeof value !== 'object' || value === null)
		return typeof value !== 'function' && typeof value !== 'symbol';
	if (seen) {
		if (seen.has(value)) return true;
		seen.add(value);
	} else if (--quickLeft < 0 || ++depth > QUICK_DEPTH) throw TRACK;
	const proto = Object.getPrototypeOf(value);
	if (proto === Array.prototype) {
		// Items by index: reading a long list through the string keys `for...in`
		// gives costs several times as much.
		const array = value as unknown[];
		let present = array.length;
		for (let index = 0; index < array.length; index++) {
			const item = array[index];
			if (item === undefined && !(index in array)) present--;
			else if (!walk(item, seen, depth)) return false;
		}
		// A clone also copies a list's other properties, which `for...in` gives
		// after its indices. Counting the keys first is cheaper than enumerating them.
		if (Object.keys(array).length === present) return true;
		let keys = 0;
		for (const key in array)
			if (++keys > present && !walk((array as any)[key], seen, depth)) return false;
		return true;
	}
	if (proto === Object.prototype) {
		for (const key in value) if (!walk((value as any)[key], seen, depth)) return false;
		return true;
	}
	if (proto === Map.prototype) {
		for (const [key, item] of value as Map<unknown, unknown>)
			if (!walk(key, seen, depth) || !walk(item, seen, depth)) return false;
		return true;
	}
	if (proto === Set.prototype) {
		for (const item of value as Set<unknown>) if (!walk(item, seen, depth)) return false;
		return true;
	}
	return proto === Date.prototype || proto === RegExp.prototype || ArrayBuffer.isView(value);
}

/** Each partition's dedicated data worker, where the page has no SharedWorker. */
const dedicated = new Map<string, Worker>();

/** Serve an owner to every tab that connects: what the app's data worker module calls. */
export function serveDataOwner(options: Parameters<typeof createDataOwner>[0]): DataOwner {
	const owner = createDataOwner({
		...options,
		fence: options.fence === 'explicit' ? 'explicit' : true,
	});
	globalThis.addEventListener('connect', (event) =>
		owner.connect((event as MessageEvent).ports[0]!),
	);
	// As a dedicated worker, each replica's page sends its port in a message.
	globalThis.addEventListener('message', (event) => {
		const port = (event as MessageEvent).ports?.[0];
		if (port) owner.connect(port);
	});
	return owner;
}
