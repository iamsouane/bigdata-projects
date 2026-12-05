// Partie 5 — Résultats matérialisés : collection seller_monthly_stats.
// Exécution : mongosh olist_db scripts/07_resultats_materialises.js
//
// Un document par couple (seller_id, mois d'achat) : CA articles + nb de commandes distinctes.
// Mêmes règles qu'en Partie 3 : CA = somme des price (hors freight_value), commandes delivered,
// mois = mois de order_purchase_timestamp. On part de order_items (1 doc = 1 ligne = 1 price) et
// on ne joint que orders (côté « 1 ») : pas de duplication des montants.
//
// Mois calculé en UTC (dates importées sans fuseau, cf. Partie 1).
// Choix de $merge (plutôt que $out) : _id = { seller_id, mois } est une clé naturelle, donc
// relancer le script remplace chaque document par sa nouvelle valeur (idempotent) ; $merge
// permettrait aussi un rafraîchissement incrémental (ex. ne recalculer que le dernier mois).

db = db.getSiblingDB("olist_db");
const show = (titre, docs) => { print("\n=== " + titre + " ==="); docs.forEach(d => print(JSON.stringify(d))); };

const pipeline = [
  // 1. Lignes des commandes livrées + date d'achat (jointure N–1 vers orders)
  { $lookup: {
      from: "orders", localField: "order_id", foreignField: "order_id", as: "o",
      pipeline: [ { $match: { order_status: "delivered" } },
                  { $project: { _id: 0, order_purchase_timestamp: 1 } } ]
  } },
  { $match: { o: { $ne: [] } } },
  { $set: { mois: { $dateToString: { format: "%Y-%m", date: { $first: "$o.order_purchase_timestamp" } } } } },
  // 2. Agrégation par (vendeur, mois)
  { $group: {
      _id: { seller_id: "$seller_id", mois: "$mois" },
      ca_articles: { $sum: "$price" },
      nb_articles: { $sum: 1 },
      commandes:   { $addToSet: "$order_id" }
  } },
  { $project: {
      _id: 1,
      seller_id: "$_id.seller_id",
      mois: "$_id.mois",
      ca_articles: { $round: [ "$ca_articles", 2 ] },
      nb_commandes: { $size: "$commandes" },
      nb_articles: 1,
      maj_le: "$$NOW"
  } },
  // 3. Écriture persistante
  { $merge: { into: "seller_monthly_stats", on: "_id",
              whenMatched: "replace", whenNotMatched: "insert" } }
];

db.order_items.aggregate(pipeline);   // $merge ne renvoie aucun document
const n1 = db.seller_monthly_stats.countDocuments();
db.order_items.aggregate(pipeline);   // 2e exécution : doit remplacer, pas dupliquer
const n2 = db.seller_monthly_stats.countDocuments();
print("=== Création ===");
print("Documents après 1re exécution :", n1, "| après 2e exécution :", n2, n1 === n2 ? "(idempotent)" : "(DOUBLONS !)");

// Index secondaires pour les lectures typiques (historique d'un vendeur, classement d'un mois)
db.seller_monthly_stats.createIndex({ seller_id: 1, mois: 1 });
db.seller_monthly_stats.createIndex({ mois: 1, ca_articles: -1 });

// ---------------------------------------------------------------------------
// Vérifications du contenu
// ---------------------------------------------------------------------------
show("Exemple de documents (triés par vendeur puis mois)",
  db.seller_monthly_stats.find({}, { maj_le: 0 }).sort({ seller_id: 1, mois: 1 }).limit(3).toArray());

show("Contrôle 1 — totaux (attendu : CA 13 221 498,11 comme en Partie 3)", db.seller_monthly_stats.aggregate([
  { $group: { _id: null, nb_docs: { $sum: 1 }, ca_total: { $sum: "$ca_articles" }, articles: { $sum: "$nb_articles" },
              vendeurs: { $addToSet: "$seller_id" }, mois: { $addToSet: "$mois" }, min_mois: { $min: "$mois" }, max_mois: { $max: "$mois" } } },
  { $project: { _id: 0, nb_docs: 1, ca_total: { $round: [ "$ca_total", 2 ] }, articles: 1,
                nb_vendeurs: { $size: "$vendeurs" }, nb_mois: { $size: "$mois" }, min_mois: 1, max_mois: 1 } }
]).toArray());

print("\n=== Contrôle 2 — unicité du couple (seller_id, mois) ===");
print("Couples en double :", db.seller_monthly_stats.aggregate([
  { $group: { _id: { s: "$seller_id", m: "$mois" }, n: { $sum: 1 } } }, { $match: { n: { $gt: 1 } } }, { $count: "n" }
]).toArray()[0]?.n ?? 0);

show("Contrôle 3 — recalcul direct sur les sources pour le vendeur n°1 de la Partie 3", (() => {
  const sid = "4869f7a5dfa277a7dca6462dcf3b52b2";
  const mat = db.seller_monthly_stats.aggregate([ { $match: { seller_id: sid } },
    { $group: { _id: null, ca: { $sum: "$ca_articles" }, cmd: { $sum: "$nb_commandes" }, mois: { $sum: 1 } } } ]).toArray()[0];
  const src = db.order_items.aggregate([ { $match: { seller_id: sid } },
    { $lookup: { from: "orders", localField: "order_id", foreignField: "order_id", as: "o",
                 pipeline: [ { $match: { order_status: "delivered" } } ] } },
    { $match: { o: { $ne: [] } } },
    { $group: { _id: null, ca: { $sum: "$price" }, cmd: { $addToSet: "$order_id" } } } ]).toArray()[0];
  return [ { source: "seller_monthly_stats", ca: Math.round(mat.ca * 100) / 100, somme_cmd_mensuelles: mat.cmd, nb_mois: mat.mois },
           { source: "order_items+orders", ca: Math.round(src.ca * 100) / 100, cmd_distinctes: src.cmd.length } ];
})());

show("Contrôle 4 — un mois de référence (connu en Partie 3) (2017-11 : CA total du mois, attendu 987 765,37)",
  db.seller_monthly_stats.aggregate([ { $match: { mois: "2017-11" } },
    { $group: { _id: "$mois", vendeurs: { $sum: 1 }, ca: { $sum: "$ca_articles" } } },
    { $project: { _id: 0, mois: "$_id", vendeurs: 1, ca: { $round: [ "$ca", 2 ] } } } ]).toArray());

show("Utilisation — top 5 (vendeur, mois) par CA, lecture directe sans $lookup",
  db.seller_monthly_stats.find({}, { _id: 0, seller_id: 1, mois: 1, ca_articles: 1, nb_commandes: 1, nb_articles: 1 })
    .sort({ ca_articles: -1 }).limit(5).toArray());

print("\nIndex de seller_monthly_stats :", JSON.stringify(db.seller_monthly_stats.getIndexes().map(i => i.key)));
print("Collections sources inchangées : order_items =", db.order_items.countDocuments(), "| orders =", db.orders.countDocuments());

// ---------------------------------------------------------------------------
// Test : écrire dans sa PROPRE collection source est-il refusé ? (collection temporaire)
// ---------------------------------------------------------------------------
print("\n=== Test $out / $merge vers la collection lue (tmp_source_test) — version", db.version(), "===");
db.tmp_source_test.drop();
db.tmp_source_test.insertMany([ { a: 1 }, { a: 2 }, { a: 3 } ]);
db.tmp_source_test.aggregate([ { $match: { a: { $gte: 2 } } }, { $out: "tmp_source_test" } ]);
print("$out vers sa source   : accepté, la collection est REMPLACÉE ->", JSON.stringify(db.tmp_source_test.find({}, { _id: 0 }).toArray()));
db.tmp_source_test.aggregate([ { $set: { b: "ajouté" } }, { $merge: { into: "tmp_source_test" } } ]);
print("$merge vers sa source : accepté, les documents sont MODIFIÉS ->", JSON.stringify(db.tmp_source_test.find({}, { _id: 0 }).toArray()));
db.tmp_source_test.drop();
