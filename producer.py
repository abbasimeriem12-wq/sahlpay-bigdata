#!/usr/bin/env python3
"""
producer.py - generateur de transactions SahlPay (version de remplacement).

Modes
  --mode file  : ecrit N evenements dans un fichier JSON Lines (historique)
  --mode kafka : publie en continu dans le topic Kafka (--rate evenements/s)

Simule : ~5 % d'evenements en retard (jusqu'a 15 min), ~2 % de doublons
(meme tx_id et meme status) et des scenarios injectes : appareil partage,
transferts circulaires A->B->C->A, comptes collecteurs. La verite terrain
est ecrite dans fraud_truth.json (utile pour la Partie 6).

Exemples
  python producer.py --mode file --n 50000 --out data/transactions_history.jsonl
  python producer.py --mode kafka --rate 20 --bootstrap localhost:9094
"""
import argparse
import heapq
import json
import math
import random
import sys
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

# (ville, poids, latitude, longitude)
CITIES = [
    ("Casablanca", 0.28, 33.5731, -7.5898), ("Rabat", 0.14, 34.0209, -6.8416),
    ("Marrakech", 0.12, 31.6295, -7.9811), ("Fès", 0.09, 34.0331, -5.0003),
    ("Tanger", 0.10, 35.7595, -5.8340), ("Agadir", 0.08, 30.4278, -9.5981),
    ("Meknès", 0.05, 33.8935, -5.5473), ("Oujda", 0.04, 34.6814, -1.9086),
    ("Kénitra", 0.05, 34.2610, -6.5802), ("Tétouan", 0.05, 35.5889, -5.3626),
]
# (categorie, poids, prefixe de nom)
CATEGORIES = [
    ("épicerie", 0.28, "Épicerie"), ("carburant", 0.14, "Station"),
    ("télécom", 0.12, "Télécom"), ("restauration", 0.18, "Restaurant"),
    ("pharmacie", 0.10, "Pharmacie"), ("e-commerce", 0.10, "Boutique en ligne"),
    ("transport", 0.04, "Transport"), ("vêtements", 0.04, "Mode"),
]
ADJ = ["Atlas", "Médina", "Al Amal", "Salam", "Baraka", "Nour", "Zitoune",
       "Andalous", "Riad", "Soleil", "Oasis", "Kasbah", "Jasmin", "Argan"]


def wchoice(rng, items, wi=1):
    return rng.choices(items, weights=[x[wi] for x in items])[0]


def ensure_merchants(path, seed=42):
    """Genere merchants.json (JSON Lines, 300 lignes) s'il n'existe pas."""
    p = Path(path)
    if p.exists():
        return
    rng = random.Random(seed)
    p.parent.mkdir(parents=True, exist_ok=True)
    with p.open("w", encoding="utf-8") as f:
        for i in range(1, 301):
            city = wchoice(rng, CITIES)
            cat = wchoice(rng, CATEGORIES)
            f.write(json.dumps({
                "merchant_id": f"M-{i:03d}",
                "name": f"{cat[2]} {rng.choice(ADJ)} {i}",
                "city": city[0],
                "category": cat[0],
                "latitude": round(city[2] + rng.uniform(-0.05, 0.05), 6),
                "longitude": round(city[3] + rng.uniform(-0.05, 0.05), 6),
            }, ensure_ascii=False) + "\n")
    print(f"[info] {p} genere (300 commercants)", file=sys.stderr)


def load_merchants(path):
    out = []
    with open(path, encoding="utf-8") as f:
        for line in f:
            if line.strip():
                m = json.loads(line)
                out.append((m.get("merchant_id") or m.get("id"),
                            m.get("city") or m.get("ville")))
    return out


class World:
    """Comptes, appareils, commercants et scenarios injectes."""

    def __init__(self, rng, merchants):
        self.rng = rng
        self.merchants = merchants
        self.merchants_by_city = defaultdict(list)
        for mid, city in merchants:
            self.merchants_by_city[city].append(mid)
        self.devices_used = set()
        self.wallets = {}  # wallet -> (ville, [appareils])

        for k in range(1000):
            self.wallets[f"W-{10000 + k}"] = (wchoice(rng, CITIES)[0], [self.new_device()])
        normal = list(self.wallets)

        # 2 % des comptes ont un 2e appareil (usage legitime)
        for w in rng.sample(normal, 20):
            self.wallets[w][1].append(self.new_device())

        # appareils partages legitimes (familles) -> faux positifs potentiels
        self.family_devices = []
        for _ in range(5):
            grp = rng.sample(normal, rng.choice([2, 3]))
            dev = self.wallets[grp[0]][1][0]
            for w in grp[1:]:
                self.wallets[w][1][0] = dev
            self.family_devices.append({"device_id": dev, "wallets": grp})

        # beneficiaires "populaires" legitimes (ex. artisans) -> faux positifs
        self.popular = rng.sample(normal, 4)

        # --- scenarios de fraude injectes ---
        self.shared_device = self.new_device()
        self.shared_wallets = []
        for k in range(12):
            w = f"W-{90001 + k}"
            self.wallets[w] = ("Casablanca", [self.new_device()])
            self.shared_wallets.append(w)

        self.cycles = []
        for c, base in enumerate([90101, 90201]):
            cyc = [f"W-{base + k}" for k in range(3)]
            for w in cyc:
                self.wallets[w] = (rng.choice(["Rabat", "Tanger"]), [self.new_device()])
            self.cycles.append(cyc)

        self.collector = "W-90301"
        self.wallets[self.collector] = ("Marrakech", [self.new_device()])
        self.collector_senders = rng.sample(normal, 40)

    def new_device(self):
        while True:
            d = f"D-{self.rng.getrandbits(24):06x}"
            if d not in self.devices_used:
                self.devices_used.add(d)
                return d

    def truth(self):
        return {
            "shared_device": {"device_id": self.shared_device, "wallets": self.shared_wallets},
            "circular_transfers": self.cycles,
            "collector_accounts": [{"wallet": self.collector, "senders": self.collector_senders}],
            "legit_family_devices": self.family_devices,
            "legit_popular_beneficiaries": self.popular,
        }

    def fraud_queue(self):
        rng, q = self.rng, []
        for w in self.shared_wallets:
            for _ in range(6):
                q.append(dict(type="P2M", payer=w, payee=rng.choice(self.merchants)[0],
                              device=self.shared_device, channel=rng.choice(["APP", "QR"]),
                              amount=round(rng.uniform(80, 900), 2)))
        for cyc in self.cycles:
            for _ in range(6):
                amt = round(rng.uniform(1500, 3000), 2)
                for a, b in zip(cyc, cyc[1:] + cyc[:1]):
                    q.append(dict(type="P2P", payer=a, payee=b, channel="APP",
                                  device=self.wallets[a][1][0], amount=amt))
        for s in self.collector_senders:
            for _ in range(2):
                q.append(dict(type="P2P", payer=s, payee=self.collector, channel="APP",
                              device=self.wallets[s][1][0], amount=round(rng.uniform(20, 80), 2)))
        rng.shuffle(q)
        return q

    def normal_tx(self):
        rng = self.rng
        payer = rng.choice(list(self.wallets)[:1000])
        city, devs = self.wallets[payer]
        if rng.random() < 0.70:
            pool = self.merchants_by_city.get(city) if rng.random() < 0.8 else None
            payee = rng.choice(pool) if pool else rng.choice(self.merchants)[0]
            return dict(type="P2M", payer=payer, payee=payee, device=rng.choice(devs),
                        channel=rng.choices(["QR", "APP", "USSD"], [0.65, 0.30, 0.05])[0],
                        amount=_amount(rng, 4.7))
        payee = rng.choice(self.popular) if rng.random() < 0.02 else rng.choice(list(self.wallets)[:1000])
        if payee == payer:
            payee = rng.choice(list(self.wallets)[:1000])
        return dict(type="P2P", payer=payer, payee=payee, device=rng.choice(devs),
                    channel=rng.choices(["APP", "USSD", "QR"], [0.70, 0.25, 0.05])[0],
                    amount=_amount(rng, 5.2))


def _amount(rng, mu):
    return round(min(max(rng.lognormvariate(mu, 1.3), 1.0), 20000.0), 2)


def fmt(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def stream(world, rng, clock, fraud_rate=0.015, dup_rate=0.02, late_rate=0.05):
    """Generateur infini d'evenements. clock(i) -> datetime UTC de l'evenement i."""
    pending, seq, i, tx_no, fq = [], 0, 0, 0, []

    def push(due, base, plan, dup=None):
        nonlocal seq
        seq += 1
        heapq.heappush(pending, (due, seq, base, plan, dup))

    def make(base, status):
        t = clock(i)
        if rng.random() < late_rate:
            t -= timedelta(seconds=rng.uniform(60, 900))
        return {"tx_id": base["tx_id"], "type": base["type"],
                "payer_wallet": base["payer"], "payee_id": base["payee"],
                "device_id": base["device"], "city": world.wallets[base["payer"]][0],
                "channel": base["channel"], "status": status,
                "amount_mad": base["amount"], "event_time": fmt(t)}

    while True:
        if pending and pending[0][0] <= i:
            _, _, base, plan, dup = heapq.heappop(pending)
            if dup is not None:
                ev = dup
            else:
                ev = make(base, plan[0])
                if len(plan) > 1:
                    push(i + rng.randint(3, 40), base, plan[1:])
                if rng.random() < dup_rate:
                    push(i + rng.randint(1, 30), None, None, dup=ev)
        else:
            if rng.random() < fraud_rate:
                if not fq:
                    fq = world.fraud_queue()
                base = fq.pop()
            else:
                base = world.normal_tx()
            tx_no += 1
            base["tx_id"] = f"TX-{tx_no:08d}"
            r = rng.random()
            if r < 0.07:
                plan = ["INITIATED", "REJECTED"]
            elif r < 0.12:
                plan = ["INITIATED", "AUTHORIZED", "REJECTED"]
            else:
                plan = ["INITIATED", "AUTHORIZED", "COMPLETED"]
                if rng.random() < 0.01:
                    plan.append("REVERSED")
            ev = make(base, plan[0])
            push(i + rng.randint(3, 40), base, plan[1:])
            if rng.random() < dup_rate:
                push(i + rng.randint(1, 30), None, None, dup=ev)
        yield ev
        i += 1


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--mode", choices=["file", "kafka"], required=True)
    ap.add_argument("--n", type=int, default=50000, help="nombre d'evenements (mode file)")
    ap.add_argument("--rate", type=float, default=20, help="evenements/s (mode kafka)")
    ap.add_argument("--out", default="data/transactions_history.jsonl")
    ap.add_argument("--span-days", type=float, default=7, help="duree couverte par l'historique")
    ap.add_argument("--merchants", default="data/merchants.json")
    ap.add_argument("--truth", default="data/fraud_truth.json")
    ap.add_argument("--topic", default="transactions")
    ap.add_argument("--bootstrap", default="localhost:9094")
    ap.add_argument("--seed", type=int, default=2026)
    a = ap.parse_args()

    ensure_merchants(a.merchants)
    rng = random.Random(a.seed)
    world = World(rng, load_merchants(a.merchants))
    Path(a.truth).parent.mkdir(parents=True, exist_ok=True)
    Path(a.truth).write_text(json.dumps(world.truth(), indent=2, ensure_ascii=False), encoding="utf-8")

    if a.mode == "file":
        end = datetime.now(timezone.utc)
        start = end - timedelta(days=a.span_days)
        step = (end - start).total_seconds() / a.n
        gen = stream(world, rng, lambda i: start + timedelta(seconds=i * step))
        Path(a.out).parent.mkdir(parents=True, exist_ok=True)
        with open(a.out, "w", encoding="utf-8") as f:
            for _ in range(a.n):
                f.write(json.dumps(next(gen), ensure_ascii=False) + "\n")
        print(f"{a.n} evenements ecrits dans {a.out} ; verite terrain : {a.truth}")
        return

    from kafka import KafkaProducer  # pip install kafka-python
    prod = KafkaProducer(bootstrap_servers=a.bootstrap, acks="all",
                         key_serializer=lambda k: k.encode(),
                         value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"))
    gen = stream(world, rng, lambda i: datetime.now(timezone.utc))
    interval, nxt, sent = 1.0 / a.rate, time.time(), 0
    print(f"Publication sur '{a.topic}' ({a.bootstrap}) a {a.rate}/s - Ctrl+C pour arreter")
    try:
        while True:
            ev = next(gen)
            prod.send(a.topic, key=ev["tx_id"], value=ev)
            sent += 1
            if sent % 200 == 0:
                print(f"{sent} evenements envoyes")
            nxt += interval
            time.sleep(max(0.0, nxt - time.time()))
    except KeyboardInterrupt:
        prod.flush()
        print(f"Arret : {sent} evenements envoyes")


if __name__ == "__main__":
    main()
