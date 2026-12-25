#!/usr/bin/env python3
"""Fast greedy 2D knapsack packer for LogicPot 'pack' family.
Usage: logicpot-pack-solver.py [instance.json]  (fetches live instance if omitted)
Prints score and writes solution JSON to logicpot-solution.json beside this file.
Maximal-rectangles free-list, items sorted by value density with several
tie-break variants; keeps the best. No network submit - caller decides.
"""
import json, sys, urllib.request, os, random, time

def load():
    if len(sys.argv) > 1:
        return json.load(open(sys.argv[1]))
    req = urllib.request.Request("https://logicpot.com/api/puzzles/current/instance",
                                 headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=20) as r:
        return json.loads(r.read())

def pack(items, W, H, key):
    free = [(0, 0, W, H)]  # x,y,w,h maximal rectangles
    placed, total = [], 0
    for it in sorted(items, key=key, reverse=True):
        best = None  # (waste, idx, x, y, pw, ph, r)
        for idx, (fx, fy, fw, fh) in enumerate(free):
            for r, (pw, ph) in enumerate([(it["w"], it["h"]), (it["h"], it["w"])]):
                if pw <= fw and ph <= fh:
                    waste = min(fw - pw, fh - ph)
                    if best is None or waste < best[0]:
                        best = (waste, idx, fx, fy, pw, ph, r)
        if best is None:
            continue
        _, _, x, y, pw, ph, r = best
        placed.append({"id": it["id"], "x": x, "y": y, "r": r})
        total += it["value"]
        # split every free rect intersecting the placed rect
        new_free = []
        for (fx, fy, fw, fh) in free:
            if x >= fx + fw or x + pw <= fx or y >= fy + fh or y + ph <= fy:
                new_free.append((fx, fy, fw, fh)); continue
            if x > fx: new_free.append((fx, fy, x - fx, fh))
            if x + pw < fx + fw: new_free.append((x + pw, fy, fx + fw - x - pw, fh))
            if y > fy: new_free.append((fx, fy, fw, y - fy))
            if y + ph < fy + fh: new_free.append((fx, y + ph, fw, fy + fh - y - ph))
        # prune contained rects
        free = [a for i, a in enumerate(new_free)
                if a[2] > 0 and a[3] > 0 and not any(
                    i != j and a[0] >= b[0] and a[1] >= b[1]
                    and a[0] + a[2] <= b[0] + b[2] and a[1] + a[3] <= b[1] + b[3]
                    for j, b in enumerate(new_free))]
    return total, placed

def main():
    inst = load()
    if inst.get("family") != "pack":
        print("family is", inst.get("family"), "- solver only handles pack"); return
    items, W, H = inst["items"], inst["width"], inst["height"]
    variants = [
        lambda i: i["value"] / (i["w"] * i["h"]),
        lambda i: i["value"] / (i["w"] * i["h"]) ** 0.9,
        lambda i: i["value"] / max(i["w"], i["h"]),
        lambda i: i["value"],
        lambda i: i["value"] / (i["w"] + i["h"]),
    ]
    best = max((pack(items, W, H, k) for k in variants), key=lambda t: t[0])
    # randomized restarts: perturbed density keys, time-budgeted
    budget = float(os.environ.get("SOLVE_SECONDS", "15"))
    deadline = time.time() + budget
    rng = random.Random(20261225)
    trials = 0
    while time.time() < deadline:
        exp = rng.uniform(0.7, 1.15)
        noise = {i["id"]: rng.uniform(0.85, 1.18) for i in items}
        key = lambda i, e=exp, n=noise: i["value"] / (i["w"] * i["h"]) ** e * n[i["id"]]
        cand = pack(items, W, H, key)
        trials += 1
        if cand[0] > best[0]:
            best = cand
    print(f"random restarts={trials} budget={budget}s")
    print(f"day={inst.get('day')} score={best[0]} baseline={inst.get('baseline')} "
          f"keeper={inst.get('keeper')} placed={len(best[1])}/{len(items)}")
    out = os.path.join(os.path.dirname(os.path.abspath(__file__)), "logicpot-solution.json")
    json.dump({"place": best[1]}, open(out, "w"))
    print("wrote", out)

if __name__ == "__main__":
    main()
