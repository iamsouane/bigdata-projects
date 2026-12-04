"""Simulateur Python : rejoue l'historique Olist sous forme d'événements Kafka (étape 2).

Modèle d'événements (choix D4-B) : deux types d'événements dans le même topic.
  - order_approved  : émis à order_approved_at. Contient UNIQUEMENT ce qui est connu à cet
                      instant (commande, client, articles, produits, vendeurs, paiements).
  - order_delivered : émis à order_delivered_customer_date. Contient la date de livraison
                      réelle, qui sert à construire le label is_delayed.
  -> L'anti-fuite est garantie par construction : aucune information postérieure à la
     validation ne voyage dans un événement order_approved.

Clé Kafka = order_id (choix D2-A) : les deux événements d'une commande vont dans la même
partition, donc Kafka garantit qu'ils sont lus dans l'ordre (approved avant delivered).

Cadence (choix D3-B) : les événements sont triés par event_time (ordre chronologique réel)
et émis à un débit fixe (--rate messages/s) : 2 ans d'historique rejoués en quelques minutes.

Anomalies (--anomaly-rate) : messages volontairement défectueux pour tester les contrôles de
qualité du streaming. Ils portent l'en-tête Kafka « anomaly » et, quand ils ont un contenu
JSON lisible, source = "simulated" : ils ne sont jamais confondus avec l'historique réel.

Usage (depuis le Mac) :
    python producer/producer.py                                   # tout l'historique, 500 msg/s
    python producer/producer.py --max-events 2000 --rate 200      # petit essai
    python producer/producer.py --anomaly-rate 0.01               # 1 % d'anomalies injectées
"""
import argparse
import json

import random
import time
from collections import Counter
from pathlib import Path

import pandas as pd
from kafka import KafkaProducer

SCHEMA_VERSION = 1
FMT = "%Y-%m-%d %H:%M:%S"  # format des dates Olist, conservé tel quel dans les événements


def clean(v):
    """Convertit une valeur pandas/numpy en type JSON : NaN/NaT -> null, numpy -> Python."""
    if v is None or pd.isna(v):          # NaN (nombre manquant) ou NaT (date manquante)
        return None
    if isinstance(v, pd.Timestamp):
        return v.strftime(FMT)
    if hasattr(v, "item"):               # numpy.int64, numpy.float64... -> int, float
        return v.item()
    return v


def load_events(data_dir: Path):
    """Lit les CSV Olist et construit la liste des événements, triée par event_time."""
    d = lambda name: data_dir / f"olist_{name}_dataset.csv"
    dates = ["order_purchase_timestamp", "order_approved_at", "order_delivered_customer_date",
             "order_estimated_delivery_date"]
    orders = pd.read_csv(d("orders"), parse_dates=dates)
    customers = pd.read_csv(d("customers"), dtype={"customer_zip_code_prefix": str})
    items = pd.read_csv(d("order_items"), parse_dates=["shipping_limit_date"])
    products = pd.read_csv(d("products"))
    sellers = pd.read_csv(d("sellers"), dtype={"seller_zip_code_prefix": str})
    payments = pd.read_csv(d("order_payments"))

    stats = Counter(commandes_total=len(orders))

    # --- Articles enrichis : produit + vendeur (une ligne par article) ---
    prod_cols = ["product_id", "product_category_name", "product_weight_g", "product_length_cm",
                 "product_height_cm", "product_width_cm", "product_photos_qty"]
    items = items.merge(products[prod_cols], on="product_id", how="left")
    items = items.merge(sellers, on="seller_id", how="left")
    item_cols = ["order_item_id", "product_id", "seller_id", "shipping_limit_date", "price",
                 "freight_value"] + prod_cols[1:] + ["seller_zip_code_prefix", "seller_city",
                                                       "seller_state"]
    # Liste d'articles par commande : une commande peut avoir plusieurs articles et vendeurs.
    # On garde le détail (tableau JSON) : l'agrégation se fera à l'étape 3.
    items_by_order = {
        oid: [{c: clean(r[c]) for c in item_cols} for r in g.to_dict("records")]
        for oid, g in items.groupby("order_id")
    }
    pay_cols = ["payment_sequential", "payment_type", "payment_installments", "payment_value"]
    pays_by_order = {
        oid: [{c: clean(r[c]) for c in pay_cols} for r in g.to_dict("records")]
        for oid, g in payments.groupby("order_id")
    }

    orders = orders.merge(customers, on="customer_id", how="left")
    events = []
    for o in orders.to_dict("records"):
        oid = o["order_id"]
        # Sans date de validation, il n'y a pas d'instant de prédiction : commande écartée.
        if pd.isna(o["order_approved_at"]):
            stats["ecartees_sans_order_approved_at"] += 1
            continue
        events.append({
            "event_id": f"{oid}-approved",      # identifiant déterministe : sert au dédoublonnage
            "event_type": "order_approved",
            "event_time": clean(o["order_approved_at"]),
            "order_id": oid,
            "source": "historical",             # observation réelle Olist (≠ "simulated")
            "schema_version": SCHEMA_VERSION,
            "order": {
                "customer_id": o["customer_id"],
                "customer_unique_id": clean(o["customer_unique_id"]),
                "customer_zip_code_prefix": clean(o["customer_zip_code_prefix"]),
                "customer_city": clean(o["customer_city"]),
                "customer_state": clean(o["customer_state"]),
                "order_purchase_timestamp": clean(o["order_purchase_timestamp"]),
                "order_approved_at": clean(o["order_approved_at"]),
                # Date estimée : affichée au client dès l'achat, donc connue à la validation.
                "order_estimated_delivery_date": clean(o["order_estimated_delivery_date"]),
                "items": items_by_order.get(oid, []),
                "payments": pays_by_order.get(oid, []),
                # Exclus volontairement (anti-fuite) : order_status (statut FINAL),
                # order_delivered_carrier_date, order_delivered_customer_date, avis clients.
            },
            "delivery": None,
        })
        stats["order_approved"] += 1

        # Événement de livraison : seulement pour les commandes livrées ayant les deux dates
        # (règle de construction du label, énoncé 3.1).
        if (o["order_status"] == "delivered" and not pd.isna(o["order_delivered_customer_date"])
                and not pd.isna(o["order_estimated_delivery_date"])):
            events.append({
                "event_id": f"{oid}-delivered",
                "event_type": "order_delivered",
                "event_time": clean(o["order_delivered_customer_date"]),
                "order_id": oid,
                "source": "historical",
                "schema_version": SCHEMA_VERSION,
                "order": None,
                "delivery": {
                    "order_delivered_customer_date": clean(o["order_delivered_customer_date"]),
                    "order_estimated_delivery_date": clean(o["order_estimated_delivery_date"]),
                },
            })
            stats["order_delivered"] += 1
        elif o["order_status"] == "delivered":
            stats["livrees_sans_date_de_livraison"] += 1

    # Rejeu chronologique (D3-B). À égalité de date, approved passe avant delivered.
    events.sort(key=lambda e: (e["event_time"], e["event_type"] != "order_approved"))
    return events, stats


def make_anomaly(ev, kind):
    """Fabrique un message défectueux à partir d'un événement réel. Renvoie des octets."""
    if kind == "duplicate":
        # Doublon technique (comme un renvoi après un timeout réseau) : copie exacte, même event_id
        return json.dumps(ev).encode()
    if kind == "malformed_json":
        return json.dumps(ev).encode()[:60]  # JSON tronqué : illisible
    bad = json.loads(json.dumps(ev))  # copie profonde
    bad["source"] = "simulated"
    bad["event_id"] = ev["event_id"] + "-sim"
    if kind == "missing_order_id":
        bad["order_id"] = None
    elif kind == "negative_price":
        if bad["order"] and bad["order"]["items"]:
            bad["order"]["items"][0]["price"] = -abs(bad["order"]["items"][0]["price"] or 1)
        else:
            bad["order_id"] = None  # événement sans article : on retombe sur un autre défaut
    return json.dumps(bad).encode()


def main():
    p = argparse.ArgumentParser(description="Simulateur d'événements de commandes Olist -> Kafka")
    p.add_argument("--bootstrap", default="localhost:9094")
    p.add_argument("--topic", default="olist.orders")
    p.add_argument("--data-dir", default="data/raw/olist", help="source des données (CSV Olist)")
    p.add_argument("--rate", type=float, default=500, help="vitesse d'émission, en messages/s")
    p.add_argument("--max-events", type=int, default=None, help="nombre d'événements (défaut : tous)")
    p.add_argument("--anomaly-rate", type=float, default=0.0,
                   help="proportion d'anomalies injectées (ex. 0.01 = 1 %%)")
    p.add_argument("--seed", type=int, default=42, help="graine du tirage des anomalies (reproductible)")
    args = p.parse_args()

    t_load = time.time()
    events, stats = load_events(Path(args.data_dir))
    if args.max_events:
        events = events[: args.max_events]
    print(f"{len(events)} événements préparés en {time.time() - t_load:.1f} s ; "
          f"période {events[0]['event_time']} -> {events[-1]['event_time']}")
    print("Préparation :", dict(stats))

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        key_serializer=lambda k: k.encode(),  # clé = order_id (D2-A), en octets
        acks="all",            # le broker confirme l'écriture avant que send() soit réussi
        retries=5,             # renvoi automatique en cas d'erreur réseau -> au moins une fois
        linger_ms=20,          # regroupe les messages par lots de 20 ms : moins d'allers-retours
        compression_type="gzip",
    )

    rng = random.Random(args.seed)
    kinds = ["duplicate", "malformed_json", "missing_order_id", "negative_price"]
    sent_type, sent_part, anomalies = Counter(), Counter(), Counter()
    futures = []

    def on_success(md):
        sent_part[md.partition] += 1  # partition choisie par Kafka à partir de la clé

    t0 = time.time()
    n = 0
    for ev in events:
        fut = producer.send(args.topic, key=ev["order_id"], value=json.dumps(ev).encode())
        fut.add_callback(on_success)
        futures.append(fut)
        sent_type[ev["event_type"]] += 1
        n += 1
        if args.anomaly_rate and rng.random() < args.anomaly_rate:
            kind = rng.choice(kinds)
            producer.send(args.topic, key=ev["order_id"], value=make_anomaly(ev, kind),
                          headers=[("anomaly", kind.encode())]).add_callback(on_success)
            anomalies[kind] += 1
            n += 1
        # Régulation du débit : le n-ième message part au plus tôt à t0 + n / rate
        wait = t0 + n / args.rate - time.time()
        if wait > 0:
            time.sleep(wait)
        if len(futures) % 20000 == 0:
            print(f"  {len(futures)} événements envoyés ({time.time() - t0:.0f} s), "
                  f"temps simulé : {ev['event_time']}")

    producer.flush()  # attend la confirmation de tous les messages en attente
    producer.close()
    dt = time.time() - t0
    print(f"\nTerminé : {n} messages en {dt:.1f} s ({n / dt:.0f} msg/s)")
    print("Événements réels par type :", dict(sent_type))
    print("Anomalies injectées       :", dict(anomalies) or "aucune")
    print("Messages par partition    :", dict(sorted(sent_part.items())))


if __name__ == "__main__":
    main()
