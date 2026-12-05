// Partie 3 — Analyses commerciales (4 pipelines).
// Exécution : mongosh olist_db scripts/05_analyses_commerciales.js
//
// Règles du sujet :
//   - CA « articles » = somme des price des lignes order_items (freight_value exclu) ;
//   - CA limité aux commandes order_status = "delivered" ;
//   - ne pas multiplier les montants par une jointure 1–N.
// Comment on évite la duplication :
//   - Q1 part de orders et agrège les articles DANS le $lookup (sous-pipeline $group) :
//     le résultat de la jointure est un seul document par commande ;
//   - Q2/Q3 partent de order_items (1 document = 1 ligne = 1 price) et ne joignent que des
//     collections côté « 1 » (orders, products, category_translation) : chaque ligne reste unique.
// Index utilisés (créés par 03_relations.js) : orders.order_id, order_items.order_id,
// products.product_id, customers.customer_id.

db = db.getSiblingDB("olist_db");
const show = (titre, docs) => { print("\n=== " + titre + " ==="); docs.forEach(d => print(JSON.stringify(d))); };
const r2 = x => Math.round(x * 100) / 100;

// ---------------------------------------------------------------------------
// Q1. Par mois d'achat : nombre de commandes livrées et CA articles (ordre chronologique)
// ---------------------------------------------------------------------------
const q1 = [
  { $match: { order_status: "delivered" } },
  { $lookup: {
      from: "order_items", localField: "order_id", foreignField: "order_id", as: "it",
      pipeline: [ { $group: { _id: null, ca: { $sum: "$price" }, n: { $sum: 1 } } } ]
  } },
  // une commande = un document ; ca = 0 si la commande n'a aucune ligne d'article
  { $set: { ca: { $ifNull: [ { $first: "$it.ca" }, 0 ] } } },
  { $group: {
      _id: { $dateToString: { format: "%Y-%m", date: "$order_purchase_timestamp" } },
      nb_commandes: { $sum: 1 },
      ca_articles: { $sum: "$ca" }
  } },
  { $sort: { _id: 1 } },
  { $project: { _id: 0, mois: "$_id", nb_commandes: 1, ca_articles: { $round: [ "$ca_articles", 2 ] } } }
];
const r1 = db.orders.aggregate(q1).toArray();
show("Q1 — commandes livrées et CA articles par mois (" + r1.length + " mois)", r1);
const tot1 = r1.reduce((a, d) => ({ n: a.n + d.nb_commandes, ca: a.ca + d.ca_articles }), { n: 0, ca: 0 });
print("Total : commandes =", tot1.n, "| CA =", r2(tot1.ca));
print("Commandes livrées sans ligne d'article :",
  db.orders.aggregate([ { $match: { order_status: "delivered" } },
    { $lookup: { from: "order_items", localField: "order_id", foreignField: "order_id", as: "it",
                 pipeline: [ { $limit: 1 } ] } },
    { $match: { it: { $size: 0 } } }, { $count: "n" } ]).toArray()[0]?.n ?? 0);
print("Contrôle anti-duplication : nb de commandes livrées =", db.orders.countDocuments({ order_status: "delivered" }));

// ---------------------------------------------------------------------------
// Étapes communes à Q2 et Q3 : lignes d'articles des commandes livrées
// (jointure N–1 vers orders : pas de duplication, une ligne reste une ligne)
// ---------------------------------------------------------------------------
const lignesLivrees = [
  { $lookup: {
      from: "orders", localField: "order_id", foreignField: "order_id", as: "o",
      pipeline: [ { $match: { order_status: "delivered" } }, { $project: { _id: 1 } } ]
  } },
  { $match: { o: { $ne: [] } } }
];

// ---------------------------------------------------------------------------
// Q2. Top 10 vendeurs par CA articles
// ---------------------------------------------------------------------------
const q2 = [
  ...lignesLivrees,
  { $group: {
      _id: "$seller_id",
      ca_articles: { $sum: "$price" },
      nb_articles: { $sum: 1 },
      commandes: { $addToSet: "$order_id" }   // max ~2000 commandes par vendeur : tableau borné
  } },
  { $sort: { ca_articles: -1 } },
  { $limit: 10 },
  { $project: { _id: 0, seller_id: "$_id", ca_articles: { $round: [ "$ca_articles", 2 ] },
                nb_articles: 1, nb_commandes: { $size: "$commandes" } } }
];
show("Q2 — top 10 vendeurs (CA articles, commandes livrées)", db.order_items.aggregate(q2).toArray());

// ---------------------------------------------------------------------------
// Q3. CA articles par catégorie (anglais si traduction disponible), top 10
// ---------------------------------------------------------------------------
const q3base = [
  ...lignesLivrees,
  { $lookup: { from: "products", localField: "product_id", foreignField: "product_id", as: "p" } },
  { $set: { cat_pt: { $first: "$p.product_category_name" } } },
  { $lookup: { from: "category_translation", localField: "cat_pt",
               foreignField: "product_category_name", as: "t" } },
  // Repli : anglais -> nom portugais (non traduit) -> "unknown" (produit sans catégorie)
  { $set: {
      categorie: { $ifNull: [ { $first: "$t.product_category_name_english" }, "$cat_pt", "unknown" ] },
      statut_cat: { $cond: [ { $gt: [ { $size: "$t" }, 0 ] }, "traduite",
                    { $cond: [ { $ifNull: [ "$cat_pt", false ] }, "non traduite (nom PT)", "absente (unknown)" ] } ] }
  } }
];
const q3 = [
  ...q3base,
  { $group: { _id: "$categorie", ca_articles: { $sum: "$price" }, nb_articles: { $sum: 1 } } },
  { $sort: { ca_articles: -1 } },
  { $limit: 10 },
  { $project: { _id: 0, categorie: "$_id", ca_articles: { $round: [ "$ca_articles", 2 ] }, nb_articles: 1 } }
];
show("Q3 — top 10 catégories (CA articles, commandes livrées)", db.order_items.aggregate(q3).toArray());
show("Q3 — traitement des catégories (toutes catégories confondues)", db.order_items.aggregate([
  ...q3base,
  { $group: { _id: { statut: "$statut_cat", categorie: { $cond: [ { $eq: [ "$statut_cat", "traduite" ] }, null, "$categorie" ] } },
              nb_lignes: { $sum: 1 }, ca_articles: { $sum: "$price" } } },
  { $sort: { "_id.statut": 1, nb_lignes: -1 } },
  { $project: { _id: 0, statut: "$_id.statut", categorie: "$_id.categorie", nb_lignes: 1,
                ca_articles: { $round: [ "$ca_articles", 2 ] } } }
]).toArray());
print("Nombre total de catégories (après repli) :",
  db.order_items.aggregate([ ...q3base, { $group: { _id: "$categorie" } }, { $count: "n" } ]).toArray()[0].n);

// ---------------------------------------------------------------------------
// Q4. Clients (customer_unique_id) ayant passé au moins 2 commandes distinctes
// Pas de CA ici : toutes les commandes sont prises en compte, quel que soit leur statut.
// ---------------------------------------------------------------------------
const q4 = [
  { $lookup: { from: "customers", localField: "customer_id", foreignField: "customer_id", as: "c",
               pipeline: [ { $project: { _id: 0, customer_unique_id: 1, customer_city: 1, customer_state: 1 } } ] } },
  { $set: { c: { $first: "$c" } } },
  { $group: {
      _id: "$c.customer_unique_id",
      commandes: { $addToSet: "$order_id" },
      customer_ids: { $addToSet: "$customer_id" },
      nb_livrees: { $sum: { $cond: [ { $eq: [ "$order_status", "delivered" ] }, 1, 0 ] } },
      premiere: { $min: "$order_purchase_timestamp" },
      derniere: { $max: "$order_purchase_timestamp" },
      ville: { $first: "$c.customer_city" }, etat: { $first: "$c.customer_state" }
  } },
  { $set: { nb_commandes: { $size: "$commandes" }, nb_customer_ids: { $size: "$customer_ids" } } },
  { $match: { nb_commandes: { $gte: 2 } } },
  { $sort: { nb_commandes: -1, _id: 1 } },
  { $project: { _id: 0, customer_unique_id: "$_id", nb_commandes: 1, nb_livrees: 1, nb_customer_ids: 1,
                ville: 1, etat: 1,
                premiere: { $dateToString: { format: "%Y-%m-%d", date: "$premiere" } },
                derniere: { $dateToString: { format: "%Y-%m-%d", date: "$derniere" } } } }
];
const r4 = db.orders.aggregate(q4).toArray();
show("Q4 — clients avec >= 2 commandes distinctes (10 premiers sur " + r4.length + ")", r4.slice(0, 10));
show("Q4 — répartition par nombre de commandes", Object.entries(
  r4.reduce((a, d) => (a[d.nb_commandes] = (a[d.nb_commandes] || 0) + 1, a), {})
).map(([k, v]) => ({ nb_commandes: +k, nb_clients: v })));
print("Clients dont >= 2 commandes livrées :", r4.filter(d => d.nb_livrees >= 2).length);
print("customer_unique_id ayant autant de customer_id que de commandes :",
  r4.filter(d => d.nb_customer_ids === d.nb_commandes).length, "/", r4.length);
print("Contrôle : customer_id avec >= 2 commandes :",
  db.orders.aggregate([ { $group: { _id: "$customer_id", n: { $sum: 1 } } },
                        { $match: { n: { $gte: 2 } } }, { $count: "n" } ]).toArray()[0]?.n ?? 0);
