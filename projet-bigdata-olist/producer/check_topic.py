"""Montre qu'un événement publié est visible dans Kafka (énoncé 5.1.4).

Affiche les offsets de fin de chaque partition (= nombre de messages), puis lit
quelques messages depuis le début de chaque partition, avec leur clé.
    python producer/check_topic.py                 # 1 message par partition
    python producer/check_topic.py --per-partition 3
"""
import argparse
import json

from kafka import KafkaConsumer, TopicPartition


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default="localhost:9094")
    p.add_argument("--topic", default="olist.orders")
    p.add_argument("--per-partition", type=int, default=1)
    args = p.parse_args()

    # Pas de group_id : on lit « en spectateur », sans enregistrer d'offset dans Kafka
    c = KafkaConsumer(bootstrap_servers=args.bootstrap, enable_auto_commit=False,
                      consumer_timeout_ms=5000)
    parts = sorted(c.partitions_for_topic(args.topic))
    tps = [TopicPartition(args.topic, p) for p in parts]
    begin, end = c.beginning_offsets(tps), c.end_offsets(tps)
    print(f"Topic {args.topic} : {len(parts)} partitions")
    for tp in tps:
        print(f"  partition {tp.partition} : offsets {begin[tp]} -> {end[tp]} "
              f"({end[tp] - begin[tp]} messages)")
    print(f"  total : {sum(end[tp] - begin[tp] for tp in tps)} messages\n")

    for tp in tps:
        c.assign([tp])                 # lecture d'UNE partition précise
        c.seek(tp, begin[tp])          # depuis son tout premier message
        for i, msg in enumerate(c):
            if i >= args.per_partition:
                break
            try:
                v = json.loads(msg.value)
                resume = {k: v.get(k) for k in ("event_type", "event_time", "source")}
            except ValueError:
                resume = {"brut": msg.value[:60]}
            print(f"partition {msg.partition} offset {msg.offset} clé={msg.key.decode()} "
                  f"en-têtes={msg.headers} {resume}")
    c.close()


if __name__ == "__main__":
    main()
