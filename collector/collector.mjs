import { createRequire } from 'module'; const require = createRequire(import.meta.url);

// src/collector/ghRun.ts
import { existsSync, readFileSync, writeFileSync, mkdtempSync } from "node:fs";
import { gzipSync, gunzipSync } from "node:zlib";
import { tmpdir } from "node:os";
import path3 from "node:path";
import { parseArgs } from "node:util";

// src/riot/rateLimiter.ts
var RateLimiter = class {
  constructor(windows, now = Date.now, sleep = (ms) => new Promise((r) => setTimeout(r, ms))) {
    this.windows = windows;
    this.now = now;
    this.sleep = sleep;
    this.stamps = windows.map(() => []);
  }
  windows;
  now;
  sleep;
  stamps;
  blockedUntil = 0;
  chain = Promise.resolve();
  /** Bloqueia todas as chamadas até `ms` a partir de agora (usado em respostas 429). */
  pause(ms) {
    this.blockedUntil = Math.max(this.blockedUntil, this.now() + ms);
  }
  /** Aguarda até haver vaga em todas as janelas e registra a chamada. */
  acquire() {
    const next = this.chain.then(() => this.waitForSlot());
    this.chain = next.catch(() => void 0);
    return next;
  }
  async waitForSlot() {
    for (; ; ) {
      const t = this.now();
      let wait = Math.max(0, this.blockedUntil - t);
      this.windows.forEach((w, i) => {
        const s = this.stamps[i];
        while (s.length && s[0] <= t - w.windowMs) s.shift();
        if (s.length >= w.limit) wait = Math.max(wait, s[0] + w.windowMs - t + 5);
      });
      if (wait <= 0) {
        this.stamps.forEach((s) => s.push(t));
        return;
      }
      await this.sleep(wait);
    }
  }
};

// src/riot/client.ts
var PLATFORM = "br1";
var REGION = "americas";
var PERSONAL_KEY_LIMITS = [
  { limit: 19, windowMs: 1e3 },
  { limit: 98, windowMs: 12e4 }
];
var RiotApiError = class extends Error {
  constructor(status2, url) {
    super(`Riot API ${status2} em ${url}`);
    this.status = status2;
    this.url = url;
  }
  status;
  url;
};
var RiotClient = class _RiotClient {
  /** Chamado quando a Riot recusa a chave (401/403: vencida ou inválida). */
  static onKeyRejected;
  limiters = /* @__PURE__ */ new Map();
  apiKey;
  limits;
  fetchImpl;
  maxRetries;
  requests = 0;
  constructor(opts = {}) {
    this.apiKey = opts.apiKey ?? process.env.RIOT_API_KEY;
    this.limits = opts.limits ?? PERSONAL_KEY_LIMITS;
    this.fetchImpl = opts.fetchImpl ?? fetch;
    this.maxRetries = opts.maxRetries ?? 4;
  }
  limiter(host) {
    let l = this.limiters.get(host);
    if (!l) {
      l = new RateLimiter(this.limits);
      this.limiters.set(host, l);
    }
    return l;
  }
  /** GET em `https://{host}.api.riotgames.com{path}`. Retorna null em 404. */
  async get(host, path4) {
    const url = `https://${host}.api.riotgames.com${path4}`;
    const limiter = this.limiter(host);
    for (let attempt = 0; ; attempt++) {
      await limiter.acquire();
      this.requests++;
      const headers = { Accept: "application/json" };
      if (this.apiKey) headers["X-Riot-Token"] = this.apiKey;
      let res;
      try {
        res = await this.fetchImpl(url, { headers, signal: AbortSignal.timeout(2e4) });
      } catch (err) {
        if (attempt >= this.maxRetries) throw err;
        await new Promise((r) => setTimeout(r, 1e3 * 2 ** attempt));
        continue;
      }
      if (res.ok) return await res.json();
      if (res.status === 404) return null;
      if (res.status === 429 || res.status >= 500) {
        if (attempt >= this.maxRetries) throw new RiotApiError(res.status, url);
        const retryAfter = Number(res.headers.get("retry-after"));
        const waitMs = retryAfter > 0 ? retryAfter * 1e3 : 1e3 * 2 ** attempt;
        limiter.pause(waitMs);
        continue;
      }
      if ((res.status === 401 || res.status === 403) && this.apiKey) _RiotClient.onKeyRejected?.(res.status);
      throw new RiotApiError(res.status, url);
    }
  }
};

// src/riot/endpoints.ts
var SHARDS = {
  BR1: { platform: "br1", region: "americas" },
  NA1: { platform: "na1", region: "americas" },
  LA1: { platform: "la1", region: "americas" },
  LA2: { platform: "la2", region: "americas" },
  EUW1: { platform: "euw1", region: "europe" },
  EUN1: { platform: "eun1", region: "europe" },
  TR1: { platform: "tr1", region: "europe" },
  KR: { platform: "kr", region: "asia" },
  JP1: { platform: "jp1", region: "asia" },
  VN2: { platform: "vn2", region: "sea" },
  SG2: { platform: "sg2", region: "sea" },
  OC1: { platform: "oc1", region: "sea" }
};
var DEFAULT_SHARD = { platform: PLATFORM, region: REGION };
var QUEUE = "RANKED_SOLO_5x5";
var APEX = {
  MASTER: "masterleagues",
  GRANDMASTER: "grandmasterleagues",
  CHALLENGER: "challengerleagues"
};
async function playersInTier(riot2, tier, division = "I", page = 1, shard = DEFAULT_SHARD) {
  const apex = APEX[tier];
  if (apex) {
    const list = await riot2.get(shard.platform, `/lol/league/v4/${apex}/by-queue/${QUEUE}`);
    return list?.entries ?? [];
  }
  return await riot2.get(
    shard.platform,
    `/lol/league/v4/entries/${QUEUE}/${tier}/${division}?page=${page}`
  ) ?? [];
}
async function rankedMatchIds(riot2, puuid, count = 20, startTime, shard = DEFAULT_SHARD) {
  const qs = new URLSearchParams({ queue: "420", type: "ranked", start: "0", count: String(count) });
  if (startTime) qs.set("startTime", String(Math.floor(startTime / 1e3)));
  return await riot2.get(shard.region, `/lol/match/v5/matches/by-puuid/${puuid}/ids?${qs}`) ?? [];
}
function match(riot2, matchId, shard = DEFAULT_SHARD) {
  return riot2.get(shard.region, `/lol/match/v5/matches/${matchId}`);
}
function timeline(riot2, matchId, shard = DEFAULT_SHARD) {
  return riot2.get(shard.region, `/lol/match/v5/matches/${matchId}/timeline`);
}

// src/data/ddragon.ts
import { mkdir, readFile, readdir, writeFile } from "node:fs/promises";
import path from "node:path";
var BASE = "https://ddragon.leagueoflegends.com";
async function getJson(url) {
  const res = await fetch(url);
  if (!res.ok) throw new Error(`Data Dragon ${res.status}: ${url}`);
  return await res.json();
}
async function cached(file2, load) {
  try {
    return JSON.parse(await readFile(file2, "utf8"));
  } catch {
    const data = await load();
    await mkdir(path.dirname(file2), { recursive: true });
    await writeFile(file2, JSON.stringify(data));
    return data;
  }
}
async function latestVersion() {
  const versions = await getJson(`${BASE}/api/versions.json`);
  return versions[0];
}
function patchOf(version) {
  return version.split(".").slice(0, 2).join(".");
}
async function loadGameData(cacheDir = "data/ddragon", version) {
  let v = version;
  if (!v) {
    try {
      v = await Promise.race([latestVersion(), new Promise((_, rej) => setTimeout(() => rej(new Error("timeout")), 8e3))]);
    } catch (err) {
      const saved2 = (await readdir(cacheDir).catch(() => [])).filter((d) => /^\d+\.\d+/.test(d));
      saved2.sort((a, b) => b.localeCompare(a, void 0, { numeric: true }));
      if (!saved2[0]) throw err;
      v = saved2[0];
    }
  }
  const dir = path.join(cacheDir, v);
  const load = (locale, kind) => cached(
    path.join(dir, `${kind}.${locale}.json`),
    () => getJson(`${BASE}/cdn/${v}/data/${locale}/${kind}.json`)
  );
  const [champs, items, itemsEn, spells, runes] = await Promise.all([
    load("pt_BR", "champion"),
    load("pt_BR", "item"),
    load("en_US", "item"),
    load("pt_BR", "summoner"),
    cached(
      path.join(dir, "runesReforged.pt_BR.json"),
      () => getJson(`${BASE}/cdn/${v}/data/pt_BR/runesReforged.json`)
    )
  ]);
  return buildGameData(v, champs.data, items.data, itemsEn.data, runes, spells.data);
}
function buildGameData(version, champs, items, itemsEn, runeTrees = [], spells = {}) {
  const champions = /* @__PURE__ */ new Map();
  const championsByName = /* @__PURE__ */ new Map();
  for (const c of Object.values(champs)) {
    champions.set(Number(c.key), c);
    championsByName.set(normalizeName(c.id), c);
    championsByName.set(normalizeName(c.name), c);
  }
  const toMap = (rec) => new Map(Object.entries(rec).map(([k, v]) => [Number(k), v]));
  const runeNames = new Map(Object.entries(STAT_SHARDS_PT).map(([k, v]) => [Number(k), v]));
  const runeIcons = /* @__PURE__ */ new Map();
  for (const tree of runeTrees) {
    runeNames.set(tree.id, tree.name);
    if (tree.icon) runeIcons.set(tree.id, tree.icon);
    for (const slot of tree.slots) for (const r of slot.runes) {
      runeNames.set(r.id, r.name);
      if (r.icon) runeIcons.set(r.id, r.icon);
    }
  }
  return {
    version,
    champions,
    championsByName,
    items: toMap(items),
    itemsEn: toMap(itemsEn),
    runeNames,
    runeTrees,
    runeIcons,
    spells: new Map(Object.values(spells).map((s) => [Number(s.key), s]))
  };
}
function normalizeName(s) {
  return s.normalize("NFD").replace(/[̀-ͯ]/g, "").replace(/[^a-z0-9]/gi, "").toLowerCase();
}
function isCompletedItem(gd2, id) {
  const it = gd2.items.get(id);
  if (!it || !it.maps["11"] || !it.gold.purchasable || it.inStore === false) return false;
  if (it.requiredChampion || it.requiredAlly) return false;
  if (it.tags.includes("Consumable") || it.tags.includes("Trinket")) return false;
  if (it.tags.includes("Boots")) return (it.depth ?? 1) >= 2 && it.gold.total >= 900 && it.gold.total < 1500;
  const buildsInto = (it.into ?? []).filter((i) => gd2.items.get(Number(i))?.gold.purchasable);
  return buildsInto.length === 0 && it.gold.total >= 2e3;
}
var STAT_SHARDS_PT = {
  5008: "For\xE7a Adaptativa",
  5005: "Velocidade de Ataque",
  5007: "Acelera\xE7\xE3o de Habilidade",
  5001: "Vida (por n\xEDvel)",
  5010: "Velocidade de Movimento",
  5011: "Vida",
  5013: "Tenacidade e Resist\xEAncia a Lentid\xE3o",
  5002: "Armadura",
  5003: "Resist\xEAncia M\xE1gica"
};

// src/riot/types.ts
var TIERS = [
  "IRON",
  "BRONZE",
  "SILVER",
  "GOLD",
  "PLATINUM",
  "EMERALD",
  "DIAMOND",
  "MASTER",
  "GRANDMASTER",
  "CHALLENGER"
];
var POSITIONS = ["TOP", "JUNGLE", "MIDDLE", "BOTTOM", "UTILITY"];

// src/engine/stats.ts
var COUNT_KEYS = [
  "champs",
  "matchups",
  "items",
  "itemsVsTag",
  "champsVsTag",
  "runes",
  "spells",
  "matchupItems",
  "matchupRunes",
  "matchupSpells",
  "synergy",
  "versus",
  "byDuration",
  "bans",
  "skillPaths",
  "skillOrders",
  "startItems",
  "buildOrders",
  "slotItems",
  "junglePaths",
  "timelineGames",
  "keystones"
];
function mergeStats(files, patchWanted) {
  const list = files.filter((f) => !!f && (!patchWanted || f.patch === patchWanted));
  if (!list.length) return void 0;
  const patch2 = list[0].patch;
  const out = emptyStats(patch2);
  out.sources = [];
  const addArr = (a, b = []) => a.forEach((_, i) => a[i] += b[i] ?? 0);
  for (const f of list.filter((x) => x.patch === patch2)) {
    addArr(out.totalMatches, f.totalMatches);
    addArr(out.banGames, f.banGames);
    for (const k of COUNT_KEYS) {
      const src = f[k];
      if (!src) continue;
      const dst = out[k] ??= {};
      for (const [key, c] of Object.entries(src)) {
        const d = dst[key] ??= emptyCounts();
        addArr(d.g, c.g);
        addArr(d.w, c.w);
      }
    }
    for (const [key, p] of Object.entries(f.perf ?? {})) {
      const d = out.perf[key] ??= emptyPerf();
      for (const field of Object.keys(d)) addArr(d[field], p[field]);
    }
    out.sources.push(...f.sources?.length ? f.sources : [{ name: "coletor", matches: f.totalMatches.reduce((a, b) => a + b, 0), generatedAt: f.generatedAt }]);
  }
  out.generatedAt = list.map((f) => f.generatedAt).sort().at(-1);
  return out;
}
var emptyCounts = () => ({ g: TIERS.map(() => 0), w: TIERS.map(() => 0) });
function emptyStats(patch2) {
  return {
    version: 1,
    patch: patch2,
    generatedAt: (/* @__PURE__ */ new Date()).toISOString(),
    totalMatches: TIERS.map(() => 0),
    champs: {},
    matchups: {},
    items: {},
    itemsVsTag: {},
    champsVsTag: {},
    runes: {},
    spells: {},
    perf: {},
    matchupItems: {},
    matchupRunes: {},
    matchupSpells: {},
    synergy: {},
    versus: {},
    byDuration: {},
    bans: {},
    banGames: TIERS.map(() => 0),
    skillPaths: {},
    startItems: {},
    buildOrders: {},
    slotItems: {},
    skillOrders: {},
    junglePaths: {},
    timelineGames: {}
  };
}
function bump(rec, key, tierIdx, win) {
  const c = rec[key] ??= emptyCounts();
  c.g[tierIdx]++;
  if (win) c.w[tierIdx]++;
}
var PERF_FIELDS = ["cs", "gold", "dmg", "kills", "deaths", "assists", "cs10", "vision"];
function emptyPerf() {
  const z = () => TIERS.map(() => 0);
  return {
    n: z(),
    minutes: z(),
    cs: z(),
    gold: z(),
    dmg: z(),
    kills: z(),
    deaths: z(),
    assists: z(),
    cs10: z(),
    vision: z(),
    nExt: z(),
    minutesExt: z(),
    wards: z(),
    kpNum: z(),
    teamKills: z()
  };
}

// src/collector/db.ts
import { DatabaseSync } from "node:sqlite";
import { mkdirSync } from "node:fs";
import path2 from "node:path";
var MatchDb = class {
  db;
  constructor(file2 = "data/matches.db") {
    mkdirSync(path2.dirname(file2), { recursive: true });
    this.db = new DatabaseSync(file2);
    this.db.exec(`
      PRAGMA journal_mode = WAL;
      CREATE TABLE IF NOT EXISTS matches (
        id TEXT PRIMARY KEY, tier TEXT NOT NULL, patch TEXT NOT NULL,
        created INTEGER NOT NULL, data TEXT NOT NULL
      );
      CREATE INDEX IF NOT EXISTS matches_patch ON matches(patch);
      CREATE TABLE IF NOT EXISTS skipped (id TEXT PRIMARY KEY);
      CREATE TABLE IF NOT EXISTS timelines (id TEXT PRIMARY KEY, data TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS pro_games (
        match_id TEXT NOT NULL, puuid TEXT NOT NULL, champion INTEGER NOT NULL,
        created INTEGER NOT NULL, data TEXT NOT NULL, PRIMARY KEY (match_id, puuid)
      );
      CREATE TABLE IF NOT EXISTS players (puuid TEXT PRIMARY KEY, tier TEXT, fetched INTEGER);
    `);
  }
  known(id) {
    return !!(this.db.prepare("SELECT 1 FROM matches WHERE id = ?").get(id) ?? this.db.prepare("SELECT 1 FROM skipped WHERE id = ?").get(id));
  }
  save(m, created) {
    this.db.prepare("INSERT OR IGNORE INTO matches (id, tier, patch, created, data) VALUES (?, ?, ?, ?, ?)").run(m.id, m.tier, m.patch, created, JSON.stringify({ d: m.duration, p: m.participants, b: m.bans }));
  }
  saveTimeline(id, t) {
    this.db.prepare("INSERT OR REPLACE INTO timelines (id, data) VALUES (?, ?)").run(id, JSON.stringify(t));
  }
  hasProGame(matchId, puuid) {
    return !!this.db.prepare("SELECT 1 FROM pro_games WHERE match_id = ? AND puuid = ?").get(matchId, puuid);
  }
  saveProGame(puuid, g) {
    this.db.prepare("INSERT OR REPLACE INTO pro_games (match_id, puuid, champion, created, data) VALUES (?, ?, ?, ?, ?)").run(g.matchId, puuid, g.champion, g.created, JSON.stringify(g));
  }
  /** Partidas de pros, mais recentes primeiro (opcionalmente de um campeão). */
  proGames(champion, limit = 50) {
    const rows = champion === void 0 ? this.db.prepare("SELECT data FROM pro_games ORDER BY created DESC LIMIT ?").all(limit) : this.db.prepare("SELECT data FROM pro_games WHERE champion = ? ORDER BY created DESC LIMIT ?").all(champion, limit);
    return rows.map((r) => JSON.parse(r.data));
  }
  /** Marca muitas partidas como já vistas de uma vez (coletor do GitHub, que começa com banco vazio). */
  skipMany(ids) {
    const st = this.db.prepare("INSERT OR IGNORE INTO skipped (id) VALUES (?)");
    this.db.exec("BEGIN");
    for (const id of ids) st.run(id);
    this.db.exec("COMMIT");
  }
  /** IDs das partidas salvas e das descartadas (para a próxima execução não baixar de novo). */
  allIds() {
    return [
      ...this.db.prepare("SELECT id FROM matches").all(),
      ...this.db.prepare("SELECT id FROM skipped").all()
    ].map((r) => r.id);
  }
  /** Jogadores lidos depois de `since` (ms), com o horário. */
  playersSince(since) {
    return this.db.prepare("SELECT puuid, tier, fetched FROM players WHERE fetched >= ?").all(since);
  }
  restorePlayers(rows) {
    const st = this.db.prepare("INSERT OR REPLACE INTO players (puuid, tier, fetched) VALUES (?, ?, ?)");
    this.db.exec("BEGIN");
    for (const r of rows) st.run(r.puuid, r.tier, r.fetched);
    this.db.exec("COMMIT");
  }
  skip(id) {
    this.db.prepare("INSERT OR IGNORE INTO skipped (id) VALUES (?)").run(id);
  }
  playerFetchedRecently(puuid, withinMs) {
    const row = this.db.prepare("SELECT fetched FROM players WHERE puuid = ?").get(puuid);
    return !!row && Date.now() - row.fetched < withinMs;
  }
  markPlayer(puuid, tier) {
    this.db.prepare("INSERT OR REPLACE INTO players (puuid, tier, fetched) VALUES (?, ?, ?)").run(puuid, tier, Date.now());
  }
  countByTier(patch2) {
    const rows = patch2 ? this.db.prepare("SELECT tier, COUNT(*) AS n FROM matches WHERE patch = ? GROUP BY tier").all(patch2) : this.db.prepare("SELECT tier, COUNT(*) AS n FROM matches GROUP BY tier").all();
    return Object.fromEntries(rows.map((r) => [r.tier, r.n]));
  }
  *iterate(patch2) {
    const stmt = patch2 ? this.db.prepare("SELECT m.id, m.tier, m.patch, m.data, t.data AS tl FROM matches m LEFT JOIN timelines t ON t.id = m.id WHERE m.patch = ?") : this.db.prepare("SELECT m.id, m.tier, m.patch, m.data, t.data AS tl FROM matches m LEFT JOIN timelines t ON t.id = m.id");
    const rows = patch2 ? stmt.iterate(patch2) : stmt.iterate();
    for (const r of rows) {
      const data = JSON.parse(r.data);
      yield {
        id: r.id,
        tier: r.tier,
        patch: r.patch,
        duration: data.d,
        participants: data.p,
        bans: data.b,
        timeline: r.tl ? JSON.parse(r.tl) : void 0
      };
    }
  }
  close() {
    this.db.close();
  }
};

// src/collector/timeline.ts
var MAP = 14800;
var SKILLS = ["", "Q", "W", "E", "R"];
function laneAt(p) {
  const d = p.y - p.x;
  if (Math.abs(d) < 2200) return "MID";
  const nearEdge = p.x < 2800 || p.y > MAP - 2800 || p.y < 2800 || p.x > MAP - 2800;
  if (!nearEdge) return "JG";
  return d > 0 ? "TOP" : "BOT";
}
function startingBuff(p, blueTeam) {
  const ownHalf = blueTeam ? p.x + p.y < MAP : p.x + p.y > MAP;
  if (!ownHalf) return "?";
  const topSide = p.y > p.x;
  return topSide === blueTeam ? "AZUL" : "VERMELHO";
}
function summarizeTimeline(tl, participants) {
  const frames = tl.info.frames;
  const events = frames.flatMap((f) => f.events);
  return participants.map((p, idx) => {
    const pid = idx + 1;
    const buys = [];
    let skills = "";
    for (const e of events) {
      if (e.participantId !== pid) continue;
      if (e.type === "ITEM_PURCHASED" && e.itemId) buys.push([e.itemId, Math.round(e.timestamp / 1e3)]);
      else if (e.type === "ITEM_UNDO" && e.beforeId) {
        const i = buys.map((b) => b[0]).lastIndexOf(e.beforeId);
        if (i >= 0) buys.splice(i, 1);
      } else if (e.type === "SKILL_LEVEL_UP" && e.levelUpType === "NORMAL" && e.skillSlot && skills.length < 18) {
        skills += SKILLS[e.skillSlot] ?? "";
      }
    }
    const out = { s: buys.filter((b) => b[1] < 60).map((b) => b[0]), b: buys, k: skills };
    if (p.teamPosition === "JUNGLE") {
      const at = (min) => frames[min]?.participantFrames[String(pid)];
      const start = at(1) ? startingBuff(at(1).position, p.teamId === 100) : "?";
      const gankEvent = events.find(
        (e) => e.type === "CHAMPION_KILL" && e.timestamp < 8 * 6e4 && e.position && (e.killerId === pid || e.assistingParticipantIds?.includes(pid))
      );
      out.j = {
        start,
        gank: gankEvent ? [Math.round(gankEvent.timestamp / 1e3), laneAt(gankEvent.position)] : null,
        cs4: at(4)?.jungleMinionsKilled ?? 0
      };
    }
    return out;
  });
}
function maxOrder(skills) {
  const count = { Q: 0, W: 0, E: 0 };
  const order = [];
  for (const s of skills) {
    if (!(s in count)) continue;
    if (++count[s] === 5) order.push(s);
  }
  const first = (s) => (skills.indexOf(s) + 100) % 100;
  for (const s of Object.keys(count).sort((a, b) => count[b] - count[a] || first(a) - first(b))) {
    if (!order.includes(s)) order.push(s);
  }
  return order.join("");
}

// src/collector/collect.ts
var DIVISIONS = ["I", "II", "III", "IV"];
var DAY = 24 * 60 * 60 * 1e3;
var MIN_DURATION_S = 15 * 60;
function compactMatch(m, tier) {
  const participants = m.info.participants.map((p) => [
    p.championId,
    POSITIONS.indexOf(p.teamPosition),
    p.teamId === 100 ? 0 : 1,
    p.win ? 1 : 0,
    [p.item0, p.item1, p.item2, p.item3, p.item4, p.item5].filter((i) => i > 0),
    [
      p.totalMinionsKilled + p.neutralMinionsKilled,
      p.goldEarned,
      p.totalDamageDealtToChampions,
      p.kills,
      p.deaths,
      p.assists,
      Math.round((p.challenges?.laneMinionsFirst10Minutes ?? 0) + (p.challenges?.jungleCsBefore10Minutes ?? 0)),
      p.visionScore,
      p.wardsPlaced,
      m.info.participants.filter((x) => x.teamId === p.teamId).reduce((s, x) => s + x.kills, 0)
    ],
    loadoutOf(p)
  ]);
  return {
    id: m.metadata.matchId,
    tier,
    patch: m.info.gameVersion.split(".").slice(0, 2).join("."),
    duration: m.info.gameDuration,
    participants,
    bans: (m.info.teams ?? []).flatMap((t) => t.bans.map((b) => b.championId)).filter((c) => c > 0)
  };
}
function loadoutOf(p) {
  const [primary, sub] = p.perks?.styles ?? [];
  if (!primary || !sub) return void 0;
  const sp = p.perks.statPerks;
  return [
    p.summoner1Id,
    p.summoner2Id,
    primary.style,
    sub.style,
    [...primary.selections, ...sub.selections].map((s) => s.perk),
    [sp.offense, sp.flex, sp.defense]
  ];
}
function isUsableMatch(m, patch2) {
  if (m.info.queueId !== 420 || m.info.gameDuration < MIN_DURATION_S) return false;
  if (patch2 && !m.info.gameVersion.startsWith(patch2 + ".")) return false;
  return m.info.participants.length === 10 && m.info.participants.every((p) => p.teamPosition);
}
async function collect(riot2, db2, opts) {
  const tiers = opts.tiers ?? [...TIERS];
  const rnd = opts.random ?? Math.random;
  const log = opts.log ?? (() => void 0);
  const perPlayer = opts.perPlayer ?? 5;
  const playerCache = /* @__PURE__ */ new Map();
  let saved2 = 0;
  let round = 0;
  let idleRounds = 0;
  const counts2 = opts.counts ?? db2.countByTier(opts.patch);
  while (saved2 < opts.targetMatches && (!opts.deadline || Date.now() < opts.deadline)) {
    const offset = round++;
    const tier = [...tiers].map((t, i) => ({ t, n: counts2[t] ?? 0, order: (i - offset + tiers.length * 1e3) % tiers.length })).sort((a, b) => a.n - b.n || a.order - b.order)[0].t;
    const apex = tier === "MASTER" || tier === "GRANDMASTER" || tier === "CHALLENGER";
    const division = apex ? "I" : DIVISIONS[Math.floor(rnd() * DIVISIONS.length)];
    const page = apex ? 1 : 1 + Math.floor(rnd() * 3);
    const cacheKey = `${tier}|${division}|${page}`;
    let players = playerCache.get(cacheKey);
    if (!players) {
      players = await playersInTier(riot2, tier, division, page, opts.shard);
      playerCache.set(cacheKey, players);
    }
    const candidates = players.filter((p) => p.puuid && !db2.playerFetchedRecently(p.puuid, DAY));
    if (!candidates.length) {
      playerCache.delete(cacheKey);
      continue;
    }
    const player = candidates[Math.floor(rnd() * candidates.length)];
    db2.markPlayer(player.puuid, tier);
    const ids = await rankedMatchIds(riot2, player.puuid, 15, Date.now() - 14 * DAY, opts.shard);
    let fromPlayer = 0;
    for (const id of ids) {
      if (fromPlayer >= perPlayer || saved2 >= opts.targetMatches) break;
      if (db2.known(id)) continue;
      const m = await match(riot2, id, opts.shard);
      if (!m || !isUsableMatch(m, opts.patch)) {
        db2.skip(id);
        continue;
      }
      db2.save(compactMatch(m, tier), m.info.gameCreation);
      if (rnd() < (opts.timelineRate ?? 0.3)) {
        const tl = await timeline(riot2, id, opts.shard);
        if (tl) db2.saveTimeline(id, summarizeTimeline(tl, m.info.participants));
      }
      counts2[tier] = (counts2[tier] ?? 0) + 1;
      saved2++;
      fromPlayer++;
    }
    idleRounds = fromPlayer ? 0 : idleRounds + 1;
    if (idleRounds > tiers.length * 20) {
      log("Nenhuma partida nova encontrada por muito tempo. Parando.");
      break;
    }
    if (fromPlayer) log(`${opts.shard ? opts.shard.platform.toUpperCase().padEnd(5) : ""}${tier.padEnd(11)} +${fromPlayer}  (total nesta coleta: ${saved2}/${opts.targetMatches}, requisi\xE7\xF5es: ${riot2.requests})`);
  }
  return saved2;
}

// src/engine/threats.ts
var SHIELDERS = /* @__PURE__ */ new Set([
  "Lulu",
  "Janna",
  "Karma",
  "Sett",
  "Yasuo",
  "Sona",
  "Seraphine",
  "Lux",
  "Orianna",
  "Ivern",
  "Renata",
  "Milio",
  "Shen",
  "Rakan",
  "Riven",
  "Camille",
  "Skarner",
  "Rumble",
  "Mordekaiser",
  "Urgot",
  "Diana",
  "Ezreal",
  "Taric",
  "Braum",
  "Morgana",
  "Nautilus",
  "Poppy",
  "Kled",
  "Gragas",
  "Galio",
  "Malphite"
]);
var HEALERS = /* @__PURE__ */ new Set([
  "Aatrox",
  "Soraka",
  "Yuumi",
  "Sona",
  "Nami",
  "Vladimir",
  "Sylas",
  "DrMundo",
  "Warwick",
  "Fiddlesticks",
  "Swain",
  "Olaf",
  "Briar",
  "Illaoi",
  "Trundle",
  "Volibear",
  "Nasus",
  "Gwen",
  "Maokai",
  "Senna",
  "Seraphine",
  "Milio",
  "Renata",
  "Irelia",
  "Udyr",
  "Zac",
  "Sion",
  "Kayn",
  "Kindred",
  "Aphelios",
  "Samira",
  "Bard",
  "Taric",
  "Janna",
  "Lulu",
  "Karma",
  "Ivern",
  "Garen",
  "Darius",
  "Belveth",
  "Viego",
  "Elise",
  "Lillia",
  "Hecarim",
  "Kled",
  "Yorick",
  "Skarner"
]);
var HEAVY_CC = /* @__PURE__ */ new Set([
  "Leona",
  "Nautilus",
  "Amumu",
  "Malphite",
  "Sejuani",
  "Lissandra",
  "Morgana",
  "Rell",
  "Alistar",
  "Thresh",
  "Maokai",
  "Ornn",
  "Zac",
  "Rammus",
  "Skarner",
  "Vi",
  "Ashe",
  "Braum",
  "Rakan",
  "Blitzcrank",
  "Pyke",
  "JarvanIV",
  "Galio",
  "Annie",
  "Veigar",
  "Neeko",
  "Seraphine",
  "Zyra",
  "Lux",
  "TwistedFate",
  "Sion",
  "Chogath",
  "Poppy",
  "Nunu",
  "Warwick",
  "Lulu",
  "Bard",
  "Renata",
  "Taliyah",
  "Syndra",
  "Sett",
  "Wukong",
  "MonkeyKing",
  "Gragas",
  "Jax",
  "Pantheon",
  "Xinzhao",
  "Leblanc",
  "Ahri",
  "Fiddlesticks",
  "Nami",
  "Janna",
  "Taric",
  "Mordekaiser",
  "Ksante",
  "Vex"
]);
var CRIT_USERS = /* @__PURE__ */ new Set([
  "Jinx",
  "Caitlyn",
  "Ashe",
  "Tristana",
  "Draven",
  "MissFortune",
  "Jhin",
  "Yasuo",
  "Yone",
  "Tryndamere",
  "Samira",
  "Xayah",
  "Aphelios",
  "Nilah",
  "Zeri",
  "Smolder",
  "Kaisa",
  "Lucian",
  "Sivir",
  "Twitch",
  "Kindred",
  "Quinn",
  "Gangplank",
  "Akshan",
  "Vayne",
  "Kogmaw",
  "Varus"
]);
function fedWeight(e) {
  if (e.kills === void 0) return 1;
  return 1 + Math.min(1.5, Math.max(0, e.kills - (e.deaths ?? 0)) / 4);
}
function itemTagCount(gd2, items, tag) {
  return items.filter((i) => gd2.items.get(i)?.tags.includes(tag)).length;
}
function threatProfile(gd2, enemies) {
  if (!enemies.some((e) => gd2.champions.has(e.championId))) return { tags: [], adShare: 0.5, reasons: {} };
  const reasons = {};
  const tags = [];
  let ad = 0;
  let ap = 0;
  const healers = [];
  const ccers = [];
  const tanks = [];
  const crits = [];
  const bursts = [];
  const shields = [];
  let fedest;
  for (const e of enemies) {
    const c = gd2.champions.get(e.championId);
    if (!c) continue;
    const items = e.items ?? [];
    let atk = c.info.attack;
    let mag = c.info.magic;
    const apItems = itemTagCount(gd2, items, "SpellDamage");
    const adItems = itemTagCount(gd2, items, "Damage");
    atk += adItems * 2;
    mag += apItems * 2;
    const total2 = atk + mag || 1;
    const w = fedWeight(e);
    ad += atk / total2 * w;
    ap += mag / total2 * w;
    if (w >= 1.75 && (!fedest || w > fedest.w)) fedest = { name: c.name, w, k: e.kills ?? 0, d: e.deaths ?? 0 };
    const sustainItems = itemTagCount(gd2, items, "LifeSteal") + itemTagCount(gd2, items, "SpellVamp");
    if (HEALERS.has(c.id) || sustainItems >= 2) healers.push(c.name);
    if (HEAVY_CC.has(c.id)) ccers.push(c.name);
    const defItems = itemTagCount(gd2, items, "Armor") + itemTagCount(gd2, items, "Health");
    if (c.tags[0] === "Tank" || c.tags.includes("Tank") && defItems >= 2 || defItems >= 4) tanks.push(c.name);
    const critItems = itemTagCount(gd2, items, "CriticalStrike");
    if (critItems >= 2 || CRIT_USERS.has(c.id) && critItems >= 1) crits.push(c.name);
    if (c.tags.includes("Assassin") || c.tags[0] === "Mage" && c.info.magic >= 8) bursts.push(c.name);
    const shieldItems = items.filter((i) => givesShield(gd2, i)).length;
    if (SHIELDERS.has(c.id) || shieldItems >= 1) shields.push(c.name);
  }
  const n = enemies.length || 1;
  const adShare = ad / (ad + ap || 1);
  const list = (xs) => xs.join(", ");
  if (adShare >= 0.65) {
    tags.push("MUITO_AD");
    reasons.MUITO_AD = `${Math.round(adShare * 100)}% do dano inimigo \xE9 f\xEDsico`;
  } else if (adShare <= 0.4) {
    tags.push("MUITO_AP");
    reasons.MUITO_AP = `${Math.round((1 - adShare) * 100)}% do dano inimigo \xE9 m\xE1gico`;
  }
  if (fedest) {
    const fedTxt = `${fedest.name} est\xE1 fed (${fedest.k}/${fedest.d})`;
    if (reasons.MUITO_AD) reasons.MUITO_AD += `; ${fedTxt}`;
    else if (reasons.MUITO_AP) reasons.MUITO_AP += `; ${fedTxt}`;
  }
  if (healers.length >= 2 || n <= 2 && healers.length >= 1) {
    tags.push("CURA");
    reasons.CURA = `${list(healers)} curam muito`;
  }
  if (ccers.length >= 3) {
    tags.push("MUITO_CC");
    reasons.MUITO_CC = `${list(ccers)} t\xEAm muito controle`;
  }
  if (tanks.length >= 2) {
    tags.push("TANQUES");
    reasons.TANQUES = `${list(tanks)} est\xE3o tanques`;
  }
  if (crits.length >= 1) {
    tags.push("CRITICO");
    reasons.CRITICO = `${list(crits)} ${crits.length > 1 ? "usam" : "usa"} cr\xEDtico`;
  }
  if (bursts.length >= 2) {
    tags.push("BURST");
    reasons.BURST = `${list(bursts)} causam dano explosivo`;
  }
  if (shields.length >= 2) {
    tags.push("ESCUDOS");
    reasons.ESCUDOS = `${list(shields)} usam muitos escudos`;
  }
  return { tags, adShare, reasons };
}
function givesShield(gd2, itemId) {
  const d = gd2.itemsEn.get(itemId)?.description ?? "";
  return /shield/i.test(d) && /(gain|grant)/i.test(d) && !/shield reaver/i.test(d);
}

// src/collector/aggregate.ts
function aggregate(gd2, matches, patch2) {
  const stats = emptyStats(patch2);
  const completed = /* @__PURE__ */ new Map();
  const isDone = (id) => {
    let v = completed.get(id);
    if (v === void 0) completed.set(id, v = isCompletedItem(gd2, id));
    return v;
  };
  for (const m of matches) {
    const t = TIERS.indexOf(m.tier);
    if (t < 0) continue;
    stats.totalMatches[t]++;
    if (m.bans?.length) {
      stats.banGames[t]++;
      for (const c of new Set(m.bans)) bump(stats.bans, String(c), t, false);
    }
    const teams = [0, 1].map((team) => m.participants.filter((p) => p[2] === team));
    const threats = teams.map(
      (team) => threatProfile(gd2, team.map(([championId, , , , items]) => ({ championId, items }))).tags
    );
    const minutes = m.duration / 60;
    const phase = minutes < 25 ? 0 : minutes < 35 ? 1 : 2;
    for (const [idx, [champ, pos, team, winFlag, items, perf, loadout]] of m.participants.entries()) {
      if (pos < 0) continue;
      const win = winFlag === 1;
      const base = `${champ}|${pos}`;
      const tl = m.timeline?.[idx];
      if (tl) addTimeline(gd2, stats, base, champ, pos, t, win, tl, isDone);
      if (loadout) {
        const [s1, s2, primary, sub, perks, shards] = loadout;
        bump(stats.runes, `${base}|${runePageKey(primary, sub, perks, shards)}`, t, win);
        bump(stats.spells, `${base}|${Math.min(s1, s2)}-${Math.max(s1, s2)}`, t, win);
      }
      if (perf) {
        for (const key of [String(pos), base]) {
          const p = stats.perf[key] ??= emptyPerf();
          p.n[t]++;
          p.minutes[t] += minutes;
          PERF_FIELDS.forEach((f, i) => p[f][t] += perf[i] ?? 0);
          if (perf[8] !== void 0 && perf[9] !== void 0) {
            p.nExt[t]++;
            p.minutesExt[t] += minutes;
            p.wards[t] += perf[8];
            p.kpNum[t] += perf[3] + perf[5];
            p.teamKills[t] += perf[9];
          }
        }
      }
      bump(stats.champs, base, t, win);
      bump(stats.byDuration, `${base}|${phase}`, t, win);
      const opponent = teams[1 - team].find((p) => p[1] === pos);
      if (opponent) {
        const vs = `${base}|${opponent[0]}`;
        bump(stats.matchups, vs, t, win);
        for (const item of new Set(items)) if (isDone(item)) bump(stats.matchupItems, `${vs}|${item}`, t, win);
        if (loadout) {
          const [s1, s2, primary, sub, perks] = loadout;
          bump(stats.matchupRunes, `${vs}|${primary}-${sub}-${perks[0]}`, t, win);
          bump(stats.matchupSpells, `${vs}|${Math.min(s1, s2)}-${Math.max(s1, s2)}`, t, win);
        }
      }
      for (const ally of teams[team]) if (ally[0] !== champ) bump(stats.synergy, `${base}|${ally[0]}`, t, win);
      for (const enemy of teams[1 - team]) bump(stats.versus, `${base}|${enemy[0]}`, t, win);
      const enemyTags = threats[1 - team];
      for (const tag of enemyTags) bump(stats.champsVsTag, `${base}|${tag}`, t, win);
      for (const item of new Set(items)) {
        if (!isDone(item)) continue;
        bump(stats.items, `${base}|${item}`, t, win);
        for (const tag of enemyTags) bump(stats.itemsVsTag, `${base}|${item}|${tag}`, t, win);
      }
    }
  }
  return stats;
}
function runePageKey(primary, sub, perks, shards) {
  return `${primary}-${sub}-${perks.join(".")}-${shards.join(".")}`;
}
function gankWindow(sec) {
  if (sec === void 0) return "sem gank";
  if (sec < 210) return "antes de 3:30";
  if (sec < 300) return "3:30-5:00";
  return "depois de 5:00";
}
function addTimeline(gd2, stats, base, champ, pos, t, win, tl, isDone) {
  bump(stats.timelineGames, base, t, win);
  if (tl.s.length) bump(stats.startItems, `${base}|${[...tl.s].sort((a, b) => a - b).join(".")}`, t, win);
  const core = [];
  for (const [item] of tl.b) {
    if (!isDone(item) || core.includes(item) || gd2.items.get(item)?.tags.includes("Boots")) continue;
    core.push(item);
    bump(stats.slotItems, `${base}|${core.length}|${item}`, t, win);
    if (core.length === 5) break;
  }
  if (core.length >= 3) bump(stats.buildOrders, `${base}|${core.slice(0, 3).join(">")}`, t, win);
  if (tl.k.length >= 9) bump(stats.skillOrders, `${base}|${maxOrder(tl.k)}`, t, win);
  if (tl.k.length >= 11) bump(stats.skillPaths, `${base}|${tl.k.slice(0, 11)}`, t, win);
  if (tl.j && pos === 1) {
    const [sec, lane] = tl.j.gank ?? [void 0, "nenhum"];
    bump(stats.junglePaths, `${champ}|${tl.j.start}|${lane}|${gankWindow(sec)}`, t, win);
  }
}

// src/collector/ghRun.ts
var { values } = parseArgs({ options: {
  work: { type: "string", default: "work" },
  minutes: { type: "string", default: "320" },
  regions: { type: "string", default: "BR1,EUW1,KR,VN2" },
  "timeline-rate": { type: "string", default: "0.3" },
  seed: { type: "string", default: "collector/seed" }
} });
var MARK = "github-v2";
var W = values.work;
var file = (n) => path3.join(W, n);
var readGz = (n) => {
  const f = path3.isAbsolute(n) || n.startsWith("..") ? path3.resolve(W, n) : file(n);
  return existsSync(f) ? gunzipSync(readFileSync(f)).toString("utf8") : "";
};
var started = Date.now();
var gd = await loadGameData(path3.join(tmpdir(), "ddragon"));
var patch = patchOf(gd.version);
var readStats = (f) => existsSync(f) ? JSON.parse(readFileSync(f, "utf8")) : void 0;
var prev = readStats(file("stats.json"));
var knownFile = "known.txt.gz";
var reset = false;
if (prev && prev.collector !== MARK) {
  console.log("stats.json da release n\xE3o \xE9 s\xF3 do coletor: recome\xE7ando do ponto de partida.");
  reset = true;
  prev = readStats(path3.join(values.seed, "stats.json"));
  knownFile = path3.join("..", values.seed, "known.txt.gz");
  if (prev) prev.collector = MARK;
}
var samePatch = prev?.patch === patch;
console.log(`Patch ${patch}. Acumulado anterior: ${prev ? `${prev.patch}, ${prev.totalMatches.reduce((a, b) => a + b, 0)} partidas` : "nenhum"}`);
var db = new MatchDb(path3.join(mkdtempSync(path3.join(tmpdir(), "rc-")), "m.db"));
var known = samePatch ? readGz(knownFile).split("\n").filter(Boolean) : [];
db.skipMany(known);
var day = Date.now() - 24 * 36e5;
db.restorePlayers(readGz("players.txt.gz").split("\n").filter(Boolean).map((l) => {
  const [puuid, tier, f] = l.split(",");
  return { puuid, tier, fetched: Number(f) };
}).filter((p) => p.fetched >= day));
console.log(`IDs j\xE1 vistos: ${known.length}`);
var keyProblem;
RiotClient.onKeyRejected = (st) => {
  keyProblem = `a Riot recusou a chave (${st}): vencida ou inv\xE1lida`;
};
if (!process.env.RIOT_API_KEY) keyProblem = "sem chave (segredo RIOT_API_KEY n\xE3o configurado)";
var riot = new RiotClient();
var deadline = started + Number(values.minutes) * 6e4;
var regions = values.regions.split(",").map((r) => r.trim().toUpperCase()).filter((r) => SHARDS[r]);
var counts = {};
var saved = 0;
if (!keyProblem) {
  const all = Promise.all(regions.map(async (r) => {
    try {
      saved += await collect(riot, db, { targetMatches: 1e9, patch, shard: SHARDS[r], counts, deadline, log: console.log, timelineRate: Number(values["timeline-rate"]) });
    } catch (e) {
      console.log(`${r}: parou \u2014 ${e instanceof RiotApiError ? `${e.status} ${e.url}` : String(e)}`);
    }
  }));
  await Promise.race([all, new Promise((r) => setTimeout(r, Math.max(0, deadline - Date.now()) + 10 * 6e4))]);
}
var fresh = aggregate(gd, db.iterate(patch), patch);
var freshN = fresh.totalMatches.reduce((a, b) => a + b, 0);
var total = mergeStats(samePatch ? [prev, fresh] : [fresh], patch);
var totalN = total.totalMatches.reduce((a, b) => a + b, 0);
total.sources = [{ name: "coletor autom\xE1tico (GitHub)", matches: totalN, generatedAt: (/* @__PURE__ */ new Date()).toISOString() }];
total.generatedAt = (/* @__PURE__ */ new Date()).toISOString();
total.collector = MARK;
if (freshN || !samePatch || reset) writeFileSync(file("stats.json"), JSON.stringify(total));
writeFileSync(file("known.txt.gz"), gzipSync(db.allIds().join("\n")));
writeFileSync(file("players.txt.gz"), gzipSync(db.playersSince(day).map((p) => `${p.puuid},${p.tier},${p.fetched}`).join("\n")));
var status = {
  at: (/* @__PURE__ */ new Date()).toISOString(),
  patch,
  newMatches: freshN,
  totalMatches: samePatch || freshN ? totalN : prev?.totalMatches.reduce((a, b) => a + b, 0) ?? 0,
  requests: riot.requests,
  minutes: Math.round((Date.now() - started) / 6e4),
  regions,
  keyProblem
};
writeFileSync(file("status.json"), JSON.stringify(status, null, 1));
console.log(JSON.stringify(status));
db.close();
process.exit(0);
