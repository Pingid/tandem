import { createEffect, createSignal, For, onCleanup, Show } from "solid-js";
import { useLive } from "../../tandem/solid.ts";
import {
  currentUser,
  log,
  pull,
  say,
  useCollection,
  useMediaQuery,
  useDb,
  type Collection,
  type MediaRow,
} from "../tandem";
import type { TableQuery } from "../../tandem/store.ts";

const users = ["alice", "bob"];

export const App = (props: { user: string }) => {
  const db = useDb();
  const [showMovies, setShowMovies] = createSignal(true);

  const queryLocal = async () => {
    const movies = await db.call("media.movies", {}, { local: true });
    say(`queryLocal media.movies → ${movies.map((m) => m.title).join(", ") || "(empty)"}`);
  };

  return (
    <main class="mx-auto flex max-w-4xl flex-col gap-5 p-4 text-sm text-zinc-800 sm:p-8 dark:text-zinc-200">
      <header class="flex flex-wrap items-baseline justify-between gap-2">
        <h1 class="text-xl font-semibold">
          tandem <span class="font-normal text-zinc-500">as {props.user}</span>
        </h1>
        <nav class="flex gap-1">
          <For each={users}>
            {(u) => (
              <a
                href={`?user=${u}`}
                class={[
                  "rounded-full px-3 py-1",
                  {
                    "bg-zinc-900 text-white dark:bg-zinc-100 dark:text-zinc-900": u === props.user,
                    "hover:bg-zinc-200 dark:hover:bg-zinc-800": u !== props.user,
                  },
                ]}
              >
                {u}
              </a>
            )}
          </For>
        </nav>
      </header>

      <p class="text-zinc-500">
        Server replies take 400ms. <code>media</code> is synced: every panel reads the same local
        table, so a write here shows everywhere at once and reaches the server in the background.
        The collections (“My movies”, “All my media”) are server-side queries; over a synced table
        they read the cache rather than fetch, so they can never undo a local write.
      </p>

      <AddForm />

      <div class="flex flex-wrap gap-2">
        <Button onClick={() => setShowMovies((s) => !s)}>{showMovies() ? "Hide" : "Show"} “My movies”</Button>
        <Button onClick={() => db.sync()}>Sync now</Button>
        <Button onClick={queryLocal}>queryLocal media.movies</Button>
        <Button onClick={() => void pull()}>Pull</Button>
      </div>

      <div class="grid gap-4 sm:grid-cols-2 lg:grid-cols-3">
        <Show when={showMovies()} fallback={<Panel title="My movies" note="unsubscribed" />}>
          <MediaPanel title="My movies" op="media.my_movies" />
        </Show>
        <MediaPanel title="All my media" op="media.mine" removable />
        <MediaPanel title="Synced (watch, no fetch)" op="media.mine" local />
      </div>

      <QueryPanel />

      <DocsPanel />

      <EventLog />
    </main>
  );
};

/** One subscription, alive while this component is mounted. */
const MediaPanel = (props: { title: string; op: Collection; removable?: boolean; local?: boolean }) => {
  const db = useDb();
  const rows = useCollection(props.op, {}, { fetch: !props.local });
  let list: HTMLUListElement | undefined;

  // Flash the list whenever the rows change.
  createEffect(rows, () => {
    list?.animate([{ backgroundColor: "rgb(250 204 21 / 0.3)" }, { backgroundColor: "transparent" }], 600);
  });

  return (
    <Panel title={props.title} note={`${rows().length} rows`}>
      <ul ref={list} class="-mx-2 rounded-md">
        <For each={rows()} fallback={<li class="px-2 py-1 text-zinc-400">nothing yet</li>}>
          {(m) => (
            <li class="flex items-center justify-between rounded px-2 py-1 hover:bg-zinc-100 dark:hover:bg-zinc-800/60">
              <span>
                {m.title} <span class="text-zinc-400">{m.kind ? "show" : "movie"}</span>
              </span>
              <Show when={props.removable}>
                <button
                  class="rounded px-2 text-zinc-400 hover:bg-red-100 hover:text-red-700 dark:hover:bg-red-950"
                  title="Remove"
                  onClick={() => db.call("media.remove", { id: m.id })}
                >
                  ×
                </button>
              </Show>
            </li>
          )}
        </For>
      </ul>
    </Panel>
  );
};

/**
 * A live table query over the synced `media` rows: typed from the generated
 * row type, run in the client's cache, re-run by every pull. Changing the
 * inputs re-keys the inner component, which swaps the subscription.
 */
const QueryPanel = () => {
  const [search, setSearch] = createSignal("");
  const [kind, setKind] = createSignal<"any" | "0" | "1">("any");
  const query = (): TableQuery<MediaRow, "id" | "title" | "kind"> => ({
    select: ["id", "title", "kind"],
    where: {
      ...(kind() === "any" ? {} : { kind: Number(kind()) }),
      ...(search() ? { title: { like: `%${search()}%` } } : {}),
    },
    orderBy: { title: "asc" },
  });

  const db = useDb();
  const [title, setTitle] = createSignal("");
  // Table writes land on the cache at once; the server confirms or refuses.
  const insert = async (as: string) => {
    // `user_id` could be left out: the client fills in its own scope.
    const row = { id: crypto.randomUUID(), user_id: as, kind: 0, title: title() || "Untitled" };
    setTitle("");
    try {
      const [stored] = await db.media.insert(row);
      say(`insert confirmed: ${stored!.title}`);
    } catch (err) {
      say(`insert refused: ${(err as Error).message}`);
    }
  };
  // `validate` runs on the client too, so this fails before anything is sent.
  const insertBlank = () =>
    db.media.insert({ id: crypto.randomUUID(), kind: 0, title: " " }).catch((e) => say(`insert refused: ${e.message}`));

  return (
    <Panel title="Live query (media.query) + writes (media.write)" note="local writes, synced in the background">
      <div class="mb-2 flex flex-wrap gap-2">
        <input
          placeholder="New title…"
          value={title()}
          onInput={(e) => setTitle(e.currentTarget.value)}
          class="min-w-0 flex-1 rounded-md border border-zinc-300 bg-transparent px-3 py-1.5 dark:border-zinc-700"
        />
        <Button onClick={() => void insert(currentUser())}>Insert</Button>
        <Button onClick={() => void insert(currentUser() === "bob" ? "alice" : "bob")}>
          Insert as {currentUser() === "bob" ? "alice" : "bob"} (refused)
        </Button>
        <Button onClick={() => void insertBlank()}>Insert blank (invalid)</Button>
      </div>
      <div class="mb-2 flex flex-wrap gap-2">
        <input
          placeholder="Title contains…"
          value={search()}
          onInput={(e) => setSearch(e.currentTarget.value)}
          class="min-w-0 flex-1 rounded-md border border-zinc-300 bg-transparent px-3 py-1.5 dark:border-zinc-700"
        />
        <select
          value={kind()}
          onChange={(e) => setKind(e.currentTarget.value as "any" | "0" | "1")}
          class="rounded-md border border-zinc-300 bg-transparent px-2 dark:border-zinc-700"
        >
          <option value="any">any kind</option>
          <option value="0">movies</option>
          <option value="1">shows</option>
        </select>
      </div>
      <code class="mb-2 block font-mono text-xs break-all text-zinc-500">{JSON.stringify(query())}</code>
      {/* One-item list keyed by the query: a new query mounts a new subscription. */}
      <For each={[JSON.stringify(query())]}>{() => <QueryRows q={query()} />}</For>
    </Panel>
  );
};

const QueryRows = (props: { q: TableQuery<MediaRow, "id" | "title" | "kind"> }) => {
  const db = useDb();
  const rows = useMediaQuery(props.q);
  const flip = (m: { id: string; kind: number }) =>
    db.media.update({ id: m.id }, { kind: m.kind ? 0 : 1 }).catch((e) => say(`update: ${e.message}`));
  const remove = (id: string) =>
    db.media.delete({ id }).then((n) => say(`deleted ${n}`), (e) => say(`delete: ${e.message}`));
  return (
    <ul class="-mx-2">
      <For each={rows()} fallback={<li class="px-2 py-1 text-zinc-400">no matches</li>}>
        {(m) => (
          <li class="flex items-center justify-between rounded px-2 py-1 hover:bg-zinc-100 dark:hover:bg-zinc-800/60">
            <span>
              {m.title} <span class="text-zinc-400">{m.kind ? "show" : "movie"}</span>
            </span>
            <span class="flex gap-1">
              <button class="rounded px-2 text-zinc-400 hover:bg-zinc-200 dark:hover:bg-zinc-700" title="Flip kind (update)" onClick={() => void flip(m)}>
                ⇄
              </button>
              <button class="rounded px-2 text-zinc-400 hover:bg-red-100 hover:text-red-700 dark:hover:bg-red-950" title="Delete" onClick={() => void remove(m.id)}>
                ×
              </button>
            </span>
          </li>
        )}
      </For>
    </ul>
  );
};

/**
 * `docs` is synced on demand: this client holds only the docs it opens.
 * Each open doc is a live `get`, kept current (pushed when someone else
 * edits it) and evicted a minute after it's closed.
 */
const DocsPanel = () => {
  const [open, setOpen] = createSignal("welcome");
  return (
    <Panel title="Docs (on demand)" note="only opened docs are synced here">
      <div class="mb-2 flex flex-wrap gap-2">
        <For each={["welcome", "team-plan", "bob-notes"]}>
          {(id) => (
            <Button onClick={() => setOpen(id)}>
              {open() === id ? "● " : ""}
              {id}
            </Button>
          )}
        </For>
      </div>
      <For each={[open()]}>{(id) => <DocView id={id} />}</For>
    </Panel>
  );
};

const DocView = (props: { id: string }) => {
  const db = useDb();
  say(`get docs ${props.id}`);
  const doc = useLive(() => db.docs.get({ id: props.id }));
  onCleanup(() => say(`close docs ${props.id}`));
  const rename = (title: string) =>
    db.docs.update({ id: props.id }, { title }).catch((e) => say(`docs: ${e.message}`));
  return (
    <Show when={doc()[0]} fallback={<p class="text-zinc-400">not here: no such doc, or not yours to read</p>}>
      {(d) => (
        <div class="flex flex-col gap-1">
          <input
            value={d().title}
            onChange={(e) => void rename(e.currentTarget.value)}
            class="rounded-md border border-zinc-300 bg-transparent px-3 py-1.5 font-medium dark:border-zinc-700"
          />
          <p class="text-zinc-500">
            {d().body} <span class="text-zinc-400">({d().owner}{d().shared ? ", shared" : ""})</span>
          </p>
        </div>
      )}
    </Show>
  );
};

const AddForm = () => {
  const db = useDb();
  const [busy, setBusy] = createSignal(false);

  const submit = async (e: SubmitEvent) => {
    e.preventDefault();
    const form = e.currentTarget as HTMLFormElement;
    const data = new FormData(form);
    const title = String(data.get("title")).trim();
    if (!title) return;
    setBusy(true);
    try {
      await db.call("media.add", { id: crypto.randomUUID(), title, kind: Number(data.get("kind")) });
      say(`added ${title}`);
      form.reset();
    } catch (err) {
      say(`add failed: ${(err as Error).message}`);
    } finally {
      setBusy(false);
    }
  };

  return (
    <form onSubmit={submit} class="flex flex-wrap gap-2">
      <input
        name="title"
        placeholder="Title"
        required
        class="min-w-0 flex-1 rounded-md border border-zinc-300 bg-transparent px-3 py-1.5 dark:border-zinc-700"
      />
      <select name="kind" class="rounded-md border border-zinc-300 bg-transparent px-2 dark:border-zinc-700">
        <option value="0">movie</option>
        <option value="1">show</option>
      </select>
      <button
        disabled={busy()}
        class="rounded-md bg-zinc-900 px-4 py-1.5 font-medium text-white disabled:opacity-50 dark:bg-zinc-100 dark:text-zinc-900"
      >
        {busy() ? "Adding…" : "Add"}
      </button>
    </form>
  );
};

const EventLog = () => (
  <Panel title="Events" note="newest first">
    <ol class="max-h-64 overflow-auto font-mono text-xs">
      <For each={log()}>
        {(line) => (
          <li class="flex gap-3 py-0.5">
            <span class="shrink-0 text-zinc-400 tabular-nums">{line.at.toFixed(2)}s</span>
            <span class="break-all">{line.text}</span>
          </li>
        )}
      </For>
    </ol>
  </Panel>
);

const Panel = (props: { title: string; note?: string; children?: any }) => (
  <section class="rounded-lg border border-zinc-200 p-3 dark:border-zinc-800">
    <h2 class="mb-2 flex justify-between font-medium">
      {props.title} <span class="font-normal text-zinc-400">{props.note}</span>
    </h2>
    {props.children}
  </section>
);

const Button = (props: { onClick: () => void; children: any }) => (
  <button
    onClick={props.onClick}
    class="rounded-md border border-zinc-300 px-3 py-1.5 hover:bg-zinc-100 dark:border-zinc-700 dark:hover:bg-zinc-800"
  >
    {props.children}
  </button>
);
