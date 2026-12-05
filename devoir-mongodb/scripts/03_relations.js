// Partie 1 — Relations entre collections et exemple de relation 1–N.
// Exécution : mongosh olist_db scripts/03_relations.js
//
// Clés de liaison :
//   orders.customer_id   -> customers.customer_id   (N–1 : chaque commande a un customer_id propre)
//   orders.order_id      -> order_items.order_id    (1–N : une commande, plusieurs lignes d'articles)
//   orders.order_id      -> reviews.order_id        (1–N : une commande peut avoir plusieurs avis)
//   orders.order_id      -> payments.order_id       (1–N : plusieurs paiements possibles)
//   order_items.product_id -> products.product_id   (N–1)
//   order_items.seller_id  -> sellers.seller_id     (N–1)
//   products.product_category_name -> category_translation.product_category_name

db = db.getSiblingDB("olist_db");

// Index temporaires pour accélérer les contrôles d'intégrité ($lookup sur clé indexée).
// (orders.customer_id n'est volontairement PAS indexé ici : réservé à la Partie 6.)
db.orders.createIndex({ order_id: 1 });
db.customers.createIndex({ customer_id: 1 });
db.order_items.createIndex({ order_id: 1 });
db.reviews.createIndex({ order_id: 1 });
db.payments.createIndex({ order_id: 1 });
db.products.createIndex({ product_id: 1 });
db.sellers.createIndex({ seller_id: 1 });

// 1. Unicité des clés côté « 1 »
const dup = (coll, f) => db[coll].aggregate([
  { $group: { _id: "$" + f, n: { $sum: 1 } } }, { $match: { n: { $gt: 1 } } }, { $count: "doublons" }
]).toArray()[0]?.doublons ?? 0;
print("=== Unicité des clés ===");
print("orders.order_id doublons       :", dup("orders", "order_id"));
print("customers.customer_id doublons :", dup("customers", "customer_id"));
print("products.product_id doublons   :", dup("products", "product_id"));
print("sellers.seller_id doublons     :", dup("sellers", "seller_id"));

// 2. Cardinalités observées : nombre de documents liés par commande
function cardinality(coll) {
  return db[coll].aggregate([
    { $group: { _id: "$order_id", n: { $sum: 1 } } },
    { $group: { _id: null, commandes: { $sum: 1 }, max: { $max: "$n" },
                plusieurs: { $sum: { $cond: [{ $gt: ["$n", 1] }, 1, 0] } } } },
    { $project: { _id: 0 } }
  ]).toArray()[0];
}
print("\n=== Cardinalités par order_id ===");
print("order_items :", JSON.stringify(cardinality("order_items")));
print("payments    :", JSON.stringify(cardinality("payments")));
print("reviews     :", JSON.stringify(cardinality("reviews")));

// 3. Exemple concret de relation 1–N : la commande avec le plus de lignes d'articles
print("\n=== Exemple 1–N : orders -> order_items ===");
const top = db.order_items.aggregate([
  { $group: { _id: "$order_id", n: { $sum: 1 } } }, { $sort: { n: -1, _id: 1 } }, { $limit: 1 }
]).toArray()[0];
db.orders.aggregate([
  { $match: { order_id: top._id } },
  { $lookup: { from: "order_items", localField: "order_id", foreignField: "order_id", as: "items" } },
  { $project: { _id: 0, order_id: 1, customer_id: 1, order_status: 1, nb_items: { $size: "$items" },
                items: { $slice: [{ $map: { input: { $sortArray: { input: "$items", sortBy: { order_item_id: 1 } } }, as: "i",
                  in: { order_item_id: "$$i.order_item_id", product_id: "$$i.product_id", price: "$$i.price" } } }, 3] } } }
]).forEach(d => printjson(d));

// 4. Contrôles d'intégrité référentielle (clés orphelines)
const orphans = (from, lf, to, ff) => db[from].aggregate([
  { $group: { _id: "$" + lf } },
  { $lookup: { from: to, localField: "_id", foreignField: ff, as: "m" } },
  { $match: { m: { $size: 0 } } }, { $count: "n" }
]).toArray()[0]?.n ?? 0;
print("\n=== Clés orphelines ===");
print("orders.customer_id absents de customers     :", orphans("orders", "customer_id", "customers", "customer_id"));
print("order_items.product_id absents de products  :", orphans("order_items", "product_id", "products", "product_id"));
print("order_items.seller_id absents de sellers    :", orphans("order_items", "seller_id", "sellers", "seller_id"));
print("order_items.order_id absents de orders      :", orphans("order_items", "order_id", "orders", "order_id"));
print("reviews.order_id absents de orders          :", orphans("reviews", "order_id", "orders", "order_id"));
print("payments.order_id absents de orders         :", orphans("payments", "order_id", "orders", "order_id"));
print("commandes sans aucun article (orders)       :", db.orders.aggregate([
  { $lookup: { from: "order_items", localField: "order_id", foreignField: "order_id", as: "i" } },
  { $match: { i: { $size: 0 } } }, { $count: "n" }]).toArray()[0]?.n ?? 0);
print("catégories produits sans traduction         :", db.products.aggregate([
  { $match: { product_category_name: { $exists: true } } },
  { $group: { _id: "$product_category_name" } },
  { $lookup: { from: "category_translation", localField: "_id", foreignField: "product_category_name", as: "t" } },
  { $match: { t: { $size: 0 } } }, { $sort: { _id: 1 } }, { $project: { _id: 1 } }]).toArray().map(x => x._id).join(", "));
print("commandes sans aucun paiement (orders)      :", db.orders.aggregate([
  { $lookup: { from: "payments", localField: "order_id", foreignField: "order_id", as: "p" } },
  { $match: { p: { $size: 0 } } }, { $count: "n" }]).toArray()[0]?.n ?? 0);

// 5. Points d'attention sur les identifiants
print("\n=== Identifiants ===");
print("reviews.review_id non uniques (valeurs)     :", dup("reviews", "review_id"));
print("customer_unique_id distincts                :", db.customers.distinct("customer_unique_id").length,
      "pour", db.customers.countDocuments(), "customer_id");

// 6. Index créés par ce script (à prendre en compte en Partie 6 : aucun sur orders.customer_id)
print("\n=== Index utilisateur présents ===");
["orders", "customers", "order_items", "reviews", "payments", "products", "sellers"].forEach(c =>
  print(c.padEnd(12), db[c].getIndexes().map(i => i.name).join(", ")));
