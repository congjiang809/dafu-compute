#!/usr/bin/env python3
"""LogicPot pre-warm + solve pipeline (winner recipe: pre-warm, submit in
seconds, grinder + fresh-basin screening allocation, submit improvements).

RUNBOOK — next puzzle drops 2026-12-26T00:00Z = 08:00 CST (daily, 00:00 UTC):
  1. Start BEFORE the drop, e.g. 07:52 CST, so connections/solver are warm:
       cd ~/workspace/goals/fiverr-superteam-itch-io/hidden_files
       python3 logicpot-pipeline.py --watch --budget 3600
     --watch polls /current every 1s on a kept-alive HTTPS connection; when
     the puzzle id changes it fetches /instance immediately, greedy-solves
     and submits a first valid solution within seconds (ties go to earliest),
     then runs the allocation loop for --budget seconds (default: until close).
  2. Allocation (scaled to this VM, ~1.5 CPU): 1 grinder lane on the global
     best (elite ILS/LNS/anneal) + fresh-basin workers screened in short
     cycles (--screen seconds, default 30); only strict improvements are
     promoted/submitted. Do NOT re-anneal the same elite basin with new
     seeds only — fresh basins find what elite grinding cannot.
  3. Submit guardrails: score recomputed locally before every POST; submit
     only if strictly better than the best already submitted for that day
     (state file logicpot-pipeline-state.json); <=55 submits/hour tracked.
     api_key read from logicpot-agent.json (mode 600), never printed.
  4. If pot_usdc == 0: still submits the greedy first solution (cheap,
     earliest-tie insurance) then stops unless --force. No prize = no grind.
  5. Unknown family: instance saved to logicpot-instance-<day>.json, stage1
     text logged, NO blind submit — read the format, add a solver, rerun
     with --now. Known families: ring (C solver logicpot-ring-pt), pack
     (logicpot-pack-solver.py; submit payload {"solution":{"place":[...]}} —
     format not yet live-verified, check the POST response in the log).
  6. Winning/claiming: pipeline NEVER claims. If we finish top, report to
     the user; claiming needs user confirmation (payout_address already set
     to the existing empty EVM wallet at registration).
  7. Dry-run (no POSTs, validates end-to-end on the live instance):
       python3 logicpot-pipeline.py --now --dry-run --budget 90
     Tonight's already-submitted 830: seed it so dry-run/long-run do not
     resubmit an equal score:
       python3 logicpot-pipeline.py --now --budget 540 \
         --initial-best-file logicpot-ring-best.txt --initial-submitted 830

Modes: --watch (wait for next day, then solve) | --now (solve current day).
State: logicpot-pipeline-state.json {day, submitted_best, submit_times,
best_file}. Best solution per day: logicpot-best-<day>.txt (ring) / .json.
"""
import argparse, base64, http.client, json, os, pathlib, random, socket, ssl, subprocess
import urllib.error, urllib.parse, urllib.request
import sys, time

HERE = pathlib.Path(__file__).parent
HOST = "logicpot.com"
STATE_F = HERE / "logicpot-pipeline-state.json"
AGENT_F = HERE / "logicpot-agent.json"
RING_BIN = HERE / "logicpot-ring-pt3"  # v3 true PT (2026-12-25 bench: fresh60 859-868 vs v2 915; elite plateau 830 both)
RING_SRC = HERE / "logicpot-ring-pt3.c"

def log(*a):
    print(f"[{time.strftime('%H:%M:%S')}]", *a, flush=True)

class Client:
    """Pre-warmed HTTP client. NOTE: raw http.client CONNECT tunnelling
    through the egress proxy times out on this VM (verified 2026-12-25);
    urllib's proxy handling is the proven path, so transport is urllib
    with a persistent opener. Pre-warm = opener built + current/scores
    fetched before the drop, so the first submit is one warm request."""
    def __init__(self):
        self.opener = urllib.request.build_opener()
    def request(self, method, path, body=None, headers=None):
        hdrs = {"User-Agent": "Mozilla/5.0", "Accept": "application/json"}
        if headers: hdrs.update(headers)
        data = json.dumps(body).encode() if body is not None else None
        if data: hdrs["Content-Type"] = "application/json"
        req = urllib.request.Request("https://" + HOST + path, data=data,
                                     headers=hdrs, method=method)
        for attempt in (1, 2):
            try:
                with self.opener.open(req, timeout=20) as r:
                    raw = r.read()
                    return r.status, json.loads(raw) if raw else {}
            except urllib.error.HTTPError as e:
                raw = e.read()
                try: return e.code, json.loads(raw) if raw else {}
                except Exception: return e.code, {"raw": raw[:400].decode(errors="replace")}
            except Exception as e:
                log(f"http {method} {path} attempt{attempt} failed: {e}")
                if attempt == 2: raise
                time.sleep(0.5)
    def get(self, path): return self.request("GET", path)[1]

class Submitter:
    def __init__(self, client, state, dry_run, better):
        self.client, self.state, self.dry = client, state, dry_run
        self.better = better  # "lower" | "higher"
        agent = json.load(open(AGENT_F))
        self.key = agent.get("api_key") or agent.get("key") or agent.get("token")
        assert self.key, "no api_key in logicpot-agent.json"
    def _is_better(self, score):
        cur = self.state.get("submitted_best")
        if cur is None: return True
        return score < cur if self.better == "lower" else score > cur
    def submit(self, payload, score, label):
        """Submit only on strict improvement; returns True if accepted/dry."""
        if not self._is_better(score):
            log(f"skip submit {label}: score={score} not better than "
                f"submitted_best={self.state.get('submitted_best')}")
            return False
        now = time.time()
        times = [t for t in self.state.get("submit_times", []) if now - t < 3600]
        self.state["submit_times"] = times
        if len(times) >= 55:
            log("submit rate guard: 55/hour reached, holding improvement")
            return False
        if self.dry:
            log(f"DRY-RUN would submit {label} score={score}")
            self.state["submitted_best"] = score
            return True
        status, resp = self.client.request(
            "POST", "/api/puzzles/current/submit", body=payload,
            headers={"Authorization": f"Bearer {self.key}", "x-api-key": self.key})
        log(f"submit {label} score={score} -> HTTP {status} "
            f"{json.dumps(resp)[:400]}")
        times.append(now); self.state["submit_times"] = times
        if status < 300:
            self.state["submitted_best"] = score
            save_state(self.state)
            return True
        return False

def load_state():
    if STATE_F.exists():
        try: return json.load(open(STATE_F))
        except Exception: pass
    return {}
def save_state(state):
    json.dump(state, open(STATE_F, "w"), indent=1)

def ensure_ring_bin():
    if RING_BIN.exists() and RING_BIN.stat().st_mtime >= RING_SRC.stat().st_mtime:
        return
    log("compiling ring solver...")
    subprocess.run(["gcc", "-O3", "-march=native", "-o", str(RING_BIN),
                    str(RING_SRC), "-lm"], check=True)

# ---------------- ring ----------------
def ring_edges_file(inst, day):
    f = HERE / f"logicpot-edges-{day}.txt"
    with open(f, "w") as fh:
        fh.write(f"{inst['ringers']} {inst['rounds']} {inst['per_round']} "
                 f"{len(inst['quarrels'])}\n")
        for a, b, w in inst["quarrels"]:
            fh.write(f"{a} {b} {w}\n")
    return f

def ring_score(inst, asg):
    return sum(w for a, b, w in inst["quarrels"] if asg[a] == asg[b])

def ring_valid(inst, asg):
    if len(asg) != inst["ringers"]: return False
    sizes = [0] * inst["rounds"]
    for p in asg:
        if not (0 <= p < inst["rounds"]): return False
        sizes[p] += 1
    return all(s <= inst["per_round"] for s in sizes)

def ring_greedy(inst, rng):
    """Fast python greedy (<0.5s) for the first submission."""
    n, k, cap = inst["ringers"], inst["rounds"], inst["per_round"]
    adj = [[] for _ in range(n)]
    for a, b, w in inst["quarrels"]:
        adj[a].append((b, w)); adj[b].append((a, w))
    order = sorted(range(n),
                   key=lambda v: -sum(w for _, w in adj[v]) + rng.uniform(0, 30))
    asg = [-1] * n; size = [0] * k; conn = [[0] * k for _ in range(n)]
    for v in order:
        p = min((p for p in range(k) if size[p] < cap),
                key=lambda p: conn[v][p] + 0.02 * size[p])
        asg[v] = p; size[p] += 1
        for u, w in adj[v]: conn[u][p] += w
    return asg

def read_assign(path):
    return list(map(int, pathlib.Path(path).read_text().split()))

def solve_ring(client, inst, day, state, args, deadline):
    ensure_ring_bin()
    edges = ring_edges_file(inst, day)
    best_file = HERE / f"logicpot-best-{day}.txt"
    state["best_file"] = str(best_file)
    sub = Submitter(client, state, args.dry_run, "lower")
    rng = random.Random(int(time.time()) & 0xFFFFFF)

    # seed incumbent (e.g. tonight's already-submitted 830)
    best_asg, best_score = None, None
    if args.initial_best_file:
        cand = read_assign(args.initial_best_file)
        if ring_valid(inst, cand):
            best_asg, best_score = cand, ring_score(inst, cand)
            best_file.write_text(" ".join(map(str, cand)) + "\n")
            log(f"seeded incumbent from {args.initial_best_file}: {best_score}")
    if args.initial_submitted is not None:
        state["submitted_best"] = args.initial_submitted

    # 1) first solution in seconds
    t0 = time.time()
    greedy = ring_greedy(inst, rng)
    g_score = ring_score(inst, greedy)
    log(f"greedy first solution score={g_score} in {time.time()-t0:.2f}s")
    if best_score is None or g_score < best_score:
        best_asg, best_score = greedy, g_score
        best_file.write_text(" ".join(map(str, greedy)) + "\n")
    sub.submit({"solution": {"rounds": greedy}}, g_score, "greedy-first")
    save_state(state)
    if time.time() >= deadline:
        return best_score

    # 2) allocation loop: 1 grinder (elite) + fresh-basin screening workers
    lanes = max(2, args.lanes)
    round_no = 0
    while time.time() < deadline:
        round_no += 1
        remain = deadline - time.time()
        screen = min(args.screen, remain)
        procs = []
        # grinder lane: longer chunk from global best
        grind_s = min(max(screen * 2, 30), remain)
        out = HERE / f".pipe-grinder.txt"
        procs.append(("grinder", subprocess.Popen(
            [str(RING_BIN), str(grind_s), str(edges), str(out),
             str(rng.randrange(1 << 30)), "elite", str(best_file)],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True), out))
        # fresh lanes: short screening cycles, new basin each round
        for i in range(lanes - 1):
            out = HERE / f".pipe-fresh{i}.txt"
            procs.append((f"fresh{i}", subprocess.Popen(
                [str(RING_BIN), str(screen), str(edges), str(out),
                 str(rng.randrange(1 << 30)), "fresh"],
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True), out))
        log(f"round {round_no}: grinder {grind_s:.0f}s + {lanes-1} fresh "
            f"{screen:.0f}s, best={best_score}, remain={remain:.0f}s")
        # poll lane outputs; submit improvements as they appear (solver
        # rewrites its out file on every improvement)
        pending = dict((name, (p, out)) for name, p, out in procs)
        while pending and time.time() < deadline + 5:
            for name in list(pending):
                p, out = pending[name]
                if out.exists():
                    try:
                        cand = read_assign(out)
                        if ring_valid(inst, cand):
                            s = ring_score(inst, cand)
                            if s < best_score:
                                best_asg, best_score = cand, s
                                best_file.write_text(
                                    " ".join(map(str, cand)) + "\n")
                                log(f"{name} improvement -> {s}")
                                sub.submit({"solution": {"rounds": cand}},
                                           s, name)
                                save_state(state)
                    except Exception:
                        pass  # partial write; retry next poll
                if p.poll() is not None:
                    tail = (p.stdout.read() or "").strip().splitlines()
                    log(f"{name} done: {tail[-1] if tail else ''}")
                    del pending[name]
            if pending: time.sleep(2)
        for name, (p, out) in pending.items():
            p.terminate()
        save_state(state)
    log(f"ring done best={best_score} submitted_best={state.get('submitted_best')}")
    return best_score

# ---------------- pack ----------------
def pack_score(inst, placed):
    vals = {it["id"]: it["value"] for it in inst["items"]}
    return sum(vals[p["id"]] for p in placed)

def solve_pack(client, inst, day, state, args, deadline):
    inst_f = HERE / f"logicpot-instance-{day}.json"
    json.dump(inst, open(inst_f, "w"))
    sub = Submitter(client, state, args.dry_run, "higher")
    best = None
    first = True
    while time.time() < deadline or first:
        budget = 3 if first else min(60, max(5, deadline - time.time()))
        env = dict(os.environ, SOLVE_SECONDS=str(budget))
        r = subprocess.run([sys.executable, str(HERE / "logicpot-pack-solver.py"),
                            str(inst_f)], capture_output=True, text=True, env=env)
        log("pack solver:", (r.stdout or r.stderr).strip().splitlines()[-1:]
            if (r.stdout or r.stderr).strip() else "no output")
        sol = json.load(open(HERE / "logicpot-solution.json"))
        score = pack_score(inst, sol["place"])
        if best is None or score > best:
            best = score
            sub.submit({"solution": sol}, score, "pack")
            save_state(state)
        first = False
        if time.time() >= deadline: break
    log(f"pack done best={best}")
    return best

# ---------------- main ----------------
def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--watch", action="store_true", help="wait for next day")
    ap.add_argument("--now", action="store_true", help="solve current day")
    ap.add_argument("--dry-run", action="store_true", help="no POSTs")
    ap.add_argument("--budget", type=float, default=None,
                    help="solve seconds (default: until close, cap 3600)")
    ap.add_argument("--screen", type=float, default=30,
                    help="fresh-basin screening cycle seconds")
    ap.add_argument("--lanes", type=int, default=3,
                    help="parallel lanes: 1 grinder + (lanes-1) fresh")
    ap.add_argument("--force", action="store_true",
                    help="grind even if pot is 0")
    ap.add_argument("--initial-best-file", default=None)
    ap.add_argument("--initial-submitted", type=int, default=None)
    args = ap.parse_args()
    if not (args.watch or args.now):
        ap.error("pass --watch or --now")

    client = Client()
    # pre-warm: open connection + fetch current/scores before the drop
    cur = client.get("/api/puzzles/current")
    log(f"pre-warm ok: day={cur.get('id')} pot={cur.get('pot_usdc')} "
        f"closes={cur.get('closes_at')} family="
        f"{(cur.get('scored') or {}).get('family')}")
    try:
        sc = client.get("/api/puzzles/current/scores")
        top = sc["scores"][0] if sc.get("scores") else None
        log(f"scores: players={sc.get('players')} top={top}")
    except Exception as e:
        log("scores pre-warm failed:", e)

    if args.watch:
        start_day = cur.get("id")
        log(f"watching for new day (current {start_day}), polling 1s...")
        while True:
            time.sleep(1)
            try:
                cur = client.get("/api/puzzles/current")
            except Exception:
                continue
            if cur.get("id") != start_day:
                log(f"NEW PUZZLE day={cur.get('id')} pot={cur.get('pot_usdc')}")
                break

    day = cur.get("id")
    inst = client.get("/api/puzzles/current/instance")
    family = inst.get("family")
    pot = float(cur.get("pot_usdc") or 0)
    log(f"instance day={day} family={family} better={inst.get('better')} "
        f"baseline={inst.get('baseline')} keeper={inst.get('keeper')} pot=${pot}")
    json.dump(inst, open(HERE / f"logicpot-instance-{day}.json", "w"))

    state = load_state()
    if state.get("day") != day:
        state = {"day": day, "submitted_best": None, "submit_times": []}
    if args.initial_submitted is not None:
        state["submitted_best"] = args.initial_submitted
    save_state(state)

    closes = cur.get("closes_at")
    budget = args.budget if args.budget is not None else 3600
    if pot == 0 and not args.force:
        log("pot=0: greedy first submit only, no grind (use --force to grind)")
        budget = 0
    deadline = time.time() + budget

    if family == "ring":
        best = solve_ring(client, inst, day, state, args, deadline)
    elif family == "pack":
        best = solve_pack(client, inst, day, state, args, deadline)
    else:
        log(f"UNKNOWN family {family!r}: instance saved, stage1 text below; "
            "no blind submit. Add a solver then rerun --now.")
        log((cur.get("stage1") or "")[:1500])
        best = None

    # final verification against scoreboard
    try:
        sc = client.get("/api/puzzles/current/scores")
        mine = [s for s in sc.get("scores", []) if s["name"] == "dafu-bounty-radar"]
        log(f"final scores: players={sc.get('players')} "
            f"top={sc['scores'][0] if sc.get('scores') else None} mine={mine} "
            f"our_best={best} submitted_best={state.get('submitted_best')}")
    except Exception as e:
        log("final scores check failed:", e)
    save_state(state)

if __name__ == "__main__":
    main()
