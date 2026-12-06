// Partie 2 — Modélisation documentaire : document de commande enrichi.
// Exécution : mongosh olist_db scripts/04_modelisation.js
//
// Choix de modèle (détaillés dans le rapport) :
//   - EMBEDDING  : lignes d'articles (items), paiements, résumé d'avis, instantané client.
//                  -> appartiennent à UNE commande, lus avec elle, bornés (max 21 items, 29 paiements, 3 avis).
//   - RÉFÉRENCES : product_id, seller_id, customer_unique_id.
//                  -> entités partagées par de nombreuses commandes ; leur fiche complète reste
//                     dans products / sellers / customers (pas de duplication massive ni de mise à jour en cascade).
//   - Dénormalisation légère : catégorie (EN) du produit et état du vendeur copiés dans chaque item,
//     champs utiles aux analyses fréquentes (CA par catégorie / par région) sans $lookup.
//
// Le pipeline ci-dessous est générique : sans le $match initial il produirait le document enrichi
// de toutes les commandes (on pourrait le matérialiser avec $merge, cf. Partie 5). Ici on ne
// l'applique qu'à une commande d'exemple et on mesure la taille des documents, sans rien écrire.

db = db.getSiblingDB("olist_db");

const enrichPipeline = [
  // Instantané client (1–1 avec la commande : customer_id est propre à chaque commande)
  { $lookup: { from: "customers", localField: "customer_id", foreignField: "customer_id", as: "c" } },
  { $set: { c: { $first: "$c" } } },

  // Lignes d'articles + catégorie traduite + état du vendeur
  { $lookup: {
      from: "order_items", localField: "order_id", foreignField: "order_id", as: "items",
      pipeline: [
        { $lookup: { from: "products", localField: "product_id", foreignField: "product_id", as: "p" } },
        { $lookup: { from: "category_translation", localField: "p.product_category_name",
                     foreignField: "product_category_name", as: "t" } },
        { $lookup: { from: "sellers", localField: "seller_id", foreignField: "seller_id", as: "s" } },
        { $sort: { order_item_id: 1 } },
        { $replaceWith: {
            order_item_id: "$order_item_id",
            product_id: "$product_id",
            category: { $ifNull: [ { $first: "$t.product_category_name_english" },
                                   { $first: "$p.product_category_name" }, "unknown" ] },
            seller_id: "$seller_id",
            seller_state: { $first: "$s.seller_state" },
            shipping_limit_date: "$shipping_limit_date",
            price: "$price",
            freight_value: "$freight_value"
        } }
      ] } },

  // Paiements
  { $lookup: {
      from: "payments", localField: "order_id", foreignField: "order_id", as: "payments",
      pipeline: [ { $sort: { payment_sequential: 1 } },
                  { $project: { _id: 0, payment_sequential: 1, payment_type: 1,
                                payment_installments: 1, payment_value: 1 } } ] } },

  // Avis (résumé : on garde score et date, pas les textes longs)
  { $lookup: {
      from: "reviews", localField: "order_id", foreignField: "order_id", as: "reviews",
      pipeline: [ { $project: { _id: 0, review_id: 1, review_score: 1, review_creation_date: 1 } } ] } },

  // Forme finale du document enrichi
  { $replaceWith: {
      _id: "$order_id",
      status: "$order_status",
      dates: {
        purchase: "$order_purchase_timestamp",
        approved: "$order_approved_at",
        delivered_carrier: "$order_delivered_carrier_date",
        delivered_customer: "$order_delivered_customer_date",
        estimated_delivery: "$order_estimated_delivery_date"
      },
      customer: {
        customer_id: "$customer_id",
        customer_unique_id: "$c.customer_unique_id",
        city: "$c.customer_city",
        state: "$c.customer_state",
        zip_code_prefix: "$c.customer_zip_code_prefix"
      },
      items: "$items",
      payments: "$payments",
      reviews: "$reviews",
      totals: {
        nb_items: { $size: "$items" },
        items_value: { $round: [ { $sum: "$items.price" }, 2 ] },
        freight_value: { $round: [ { $sum: "$items.freight_value" }, 2 ] },
        paid_value: { $round: [ { $sum: "$payments.payment_value" }, 2 ] }
      }
  } }
];

// 1. Choix d'une commande d'exemple : livrée, 2 à 3 articles, au moins 2 vendeurs distincts
const candidate = db.order_items.aggregate([
  { $group: { _id: "$order_id", n: { $sum: 1 }, sellers: { $addToSet: "$seller_id" },
              products: { $addToSet: "$product_id" } } },
  { $match: { n: { $gte: 2, $lte: 3 }, "sellers.1": { $exists: true }, "products.1": { $exists: true } } },
  { $lookup: { from: "orders", localField: "_id", foreignField: "order_id", as: "o",
               pipeline: [ { $match: { order_status: "delivered" } } ] } },
  { $match: { "o.0": { $exists: true } } },
  { $lookup: { from: "reviews", localField: "_id", foreignField: "order_id", as: "r" } },
  { $match: { "r.0": { $exists: true } } },
  { $sort: { _id: 1 } },
  { $limit: 1 }
]).toArray()[0];

print("=== Document de commande enrichi (exemple) ===");
const example = db.orders.aggregate([ { $match: { order_id: candidate._id } }, ...enrichPipeline ]).toArray()[0];
printjson(example);

// 2. Statistiques globales sur les documents enrichis (toutes les commandes) :
//    taille BSON (justifie l'embedding), cas limites et repli des catégories.
const translated = db.category_translation.distinct("product_category_name_english");
print("\n=== Documents enrichis : taille et cas limites (toutes les commandes) ===");
const t0 = Date.now();
const stats = db.orders.aggregate([
  ...enrichPipeline,
  { $set: { _size: { $bsonSize: "$$ROOT" } } },   // taille mesurée avant tout champ technique
  { $set: { _gap: { $abs: { $subtract: [ "$totals.paid_value",
                     { $add: [ "$totals.items_value", "$totals.freight_value" ] } ] } } } },
  { $group: { _id: null, commandes: { $sum: 1 },
              moy_octets: { $avg: "$_size" },
              max_octets: { $max: "$_size" },
              max_items: { $max: "$totals.nb_items" },
              sans_article: { $sum: { $cond: [ { $eq: [ "$totals.nb_items", 0 ] }, 1, 0 ] } },
              sans_paiement: { $sum: { $cond: [ { $eq: [ { $size: "$payments" }, 0 ] }, 1, 0 ] } },
              avec_articles_et_paiement: { $sum: { $cond: [ { $and: [
                  { $gt: [ "$totals.nb_items", 0 ] }, { $gt: [ { $size: "$payments" }, 0 ] } ] }, 1, 0 ] } },
              paye_egal_articles_plus_port: { $sum: { $cond: [ { $and: [
                  { $gt: [ "$totals.nb_items", 0 ] }, { $gt: [ { $size: "$payments" }, 0 ] },
                  { $lte: [ "$_gap", 0.01 ] } ] }, 1, 0 ] } },
              lignes_unknown: { $sum: { $size: { $filter: { input: "$items",
                  cond: { $eq: [ "$$this.category", "unknown" ] } } } } },
              lignes_non_traduites: { $sum: { $size: { $filter: { input: "$items",
                  cond: { $and: [ { $ne: [ "$$this.category", "unknown" ] },
                                  { $not: { $in: [ "$$this.category", translated ] } } ] } } } } } } },
  { $set: { moy_octets: { $round: [ "$moy_octets", 0 ] } } },
  { $unset: "_id" }
], { allowDiskUse: true }).toArray()[0];
printjson(stats);
print("Limite d'un document MongoDB : 16 777 216 octets (16 Mo). Durée du calcul :", Date.now() - t0, "ms");
