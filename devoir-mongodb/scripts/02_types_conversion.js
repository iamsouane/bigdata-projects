// Partie 1 — Exploration des types et conversions.
// Exécution : mongosh olist_db scripts/02_types_conversion.js
// Script idempotent : chaque conversion ne touche que les valeurs qui ne sont pas encore du bon type.

db = db.getSiblingDB("olist_db");

// ---------------------------------------------------------------------------
// 1. Examen des types AVANT conversion
// ---------------------------------------------------------------------------
function typeOf(coll, field) {
  return db[coll].aggregate([
    { $group: { _id: { $type: "$" + field }, n: { $sum: 1 } } },
    { $sort: { n: -1 } }
  ]).toArray().map(x => `${x._id}: ${x.n}`).join(", ");
}

print("=== Types avant conversion ===");
print("orders.order_purchase_timestamp :", typeOf("orders", "order_purchase_timestamp"));
print("order_items.price               :", typeOf("order_items", "price"));
print("payments.payment_value          :", typeOf("payments", "payment_value"));

// ---------------------------------------------------------------------------
// 2. Conversions
// ---------------------------------------------------------------------------
// Dates : format source "YYYY-MM-DD HH:MM:SS" (heure locale brésilienne, sans fuseau).
// Elles sont stockées telles quelles en Date (UTC « naïf ») : aucun décalage n'est appliqué,
// ce qui conserve le mois/jour d'origine pour les regroupements.
// Avec --ignoreBlanks, une date vide est un champ ABSENT : la condition $type: "string"
// l'ignore, il reste absent (pas de null ni de date invalide créés).
const toDate = f => ({
  [f]: {
    $cond: [
      { $eq: [{ $type: "$" + f }, "string"] },
      { $dateFromString: { dateString: "$" + f, format: "%Y-%m-%d %H:%M:%S" } },
      "$" + f
    ]
  }
});

function convertDates(coll, fields) {
  for (const f of fields) {
    const r = db[coll].updateMany({ [f]: { $type: "string" } }, [{ $set: toDate(f) }]);
    print(`${coll}.${f} -> Date : ${r.modifiedCount} document(s)`);
  }
}

// Nombres : $toDouble / $toInt (déjà inférés par mongoimport, on le garantit explicitement).
function convertNum(coll, field, op, target) {
  const r = db[coll].updateMany(
    { [field]: { $exists: true, $not: { $type: target } } },
    [{ $set: { [field]: { [op]: "$" + field } } }]
  );
  print(`${coll}.${field} -> ${target} : ${r.modifiedCount} document(s)`);
}

// Textes mal inférés en nombre par mongoimport -> string
function convertStr(coll, field) {
  const r = db[coll].updateMany(
    { [field]: { $exists: true, $not: { $type: "string" } } },
    [{ $set: { [field]: { $toString: "$" + field } } }]
  );
  print(`${coll}.${field} -> string : ${r.modifiedCount} document(s)`);
}

// Codes postaux : int -> string sur 5 caractères (restitue le zéro initial : 1037 -> "01037")
function convertZip(coll, field) {
  const r = db[coll].updateMany(
    { [field]: { $type: "number" } },
    [{ $set: { [field]: {
      $substrCP: [
        { $concat: ["00000", { $toString: "$" + field }] },
        { $subtract: [{ $strLenCP: { $concat: ["00000", { $toString: "$" + field }] } }, 5] },
        5
      ]
    } } }]
  );
  print(`${coll}.${field} -> string 5 car. : ${r.modifiedCount} document(s)`);
}

print("\n=== Conversions ===");
convertDates("orders", [
  "order_purchase_timestamp", "order_approved_at", "order_delivered_carrier_date",
  "order_delivered_customer_date", "order_estimated_delivery_date"
]);
convertDates("order_items", ["shipping_limit_date"]);
convertDates("reviews", ["review_creation_date", "review_answer_timestamp"]);

convertNum("order_items", "price", "$toDouble", "double");
convertNum("order_items", "freight_value", "$toDouble", "double");
convertNum("order_items", "order_item_id", "$toInt", "int");
convertNum("payments", "payment_value", "$toDouble", "double");
convertNum("payments", "payment_installments", "$toInt", "int");
convertNum("payments", "payment_sequential", "$toInt", "int");
convertNum("reviews", "review_score", "$toInt", "int");

convertStr("reviews", "review_comment_title");
convertStr("reviews", "review_comment_message");
convertStr("sellers", "seller_city");
convertStr("customers", "customer_city");

convertZip("customers", "customer_zip_code_prefix");
convertZip("sellers", "seller_zip_code_prefix");
convertZip("geolocation", "geolocation_zip_code_prefix");

// ---------------------------------------------------------------------------
// 3. Vérification APRÈS conversion
// ---------------------------------------------------------------------------
print("\n=== Types après conversion ===");
print("orders.order_purchase_timestamp :", typeOf("orders", "order_purchase_timestamp"));
print("orders.order_delivered_customer_date :", typeOf("orders", "order_delivered_customer_date"));
print("order_items.price               :", typeOf("order_items", "price"));
print("payments.payment_value          :", typeOf("payments", "payment_value"));

print("\n=== Vérification sur trois documents ===");
db.orders.aggregate([
  { $sort: { order_id: 1 } }, { $limit: 3 },
  { $project: { _id: 0, order_id: 1, order_purchase_timestamp: 1,
                type_date: { $type: "$order_purchase_timestamp" } } }
]).forEach(d => printjson(d));
db.order_items.aggregate([
  { $sort: { order_id: 1, order_item_id: 1 } }, { $limit: 3 },
  { $project: { _id: 0, order_id: 1, price: 1, type_price: { $type: "$price" } } }
]).forEach(d => printjson(d));
db.payments.aggregate([
  { $sort: { order_id: 1, payment_sequential: 1 } }, { $limit: 3 },
  { $project: { _id: 0, order_id: 1, payment_value: 1, type_payment: { $type: "$payment_value" } } }
]).forEach(d => printjson(d));

print("\n=== Valeurs manquantes (champs absents) ===");
print("orders sans order_approved_at             :", db.orders.countDocuments({ order_approved_at: { $exists: false } }));
print("orders sans order_delivered_carrier_date  :", db.orders.countDocuments({ order_delivered_carrier_date: { $exists: false } }));
print("orders sans order_delivered_customer_date :", db.orders.countDocuments({ order_delivered_customer_date: { $exists: false } }));
print("  dont status delivered                   :", db.orders.countDocuments({ order_status: "delivered", order_delivered_customer_date: { $exists: false } }));
print("products sans product_category_name       :", db.products.countDocuments({ product_category_name: { $exists: false } }));
