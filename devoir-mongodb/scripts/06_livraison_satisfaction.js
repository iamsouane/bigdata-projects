// Partie 4 — Livraison et satisfaction.
// Exécution : mongosh olist_db scripts/06_livraison_satisfaction.js
//
// Champs utilisés (tous convertis en Date en Partie 1) :
//   order_purchase_timestamp       : date d'achat (début du délai, et mois d'analyse)
//   order_delivered_customer_date  : date de réception par le client (fin du délai)
//   order_estimated_delivery_date  : date de livraison promise (à minuit, sans heure)
//   reviews.review_score           : note de 1 à 5
// Index utilisé : reviews.order_id (créé par 03_relations.js).

db = db.getSiblingDB("olist_db");
const show = (titre, docs) => { print("\n=== " + titre + " ==="); docs.forEach(d => print(JSON.stringify(d))); };
const JOUR = 1000 * 60 * 60 * 24;

// ---------------------------------------------------------------------------
// Périmètre et exclusions
// ---------------------------------------------------------------------------
print("=== Périmètre ===");
const nbLivrees = db.orders.countDocuments({ order_status: "delivered" });
const filtreDelai = { order_status: "delivered",
                      order_purchase_timestamp: { $type: "date" },
                      order_delivered_customer_date: { $type: "date" } };
const nbRetenues = db.orders.countDocuments(filtreDelai);
print("Commandes delivered                          :", nbLivrees);
print("  dont sans order_delivered_customer_date    :", db.orders.countDocuments({ order_status: "delivered", order_delivered_customer_date: { $exists: false } }));
print("  dont sans order_purchase_timestamp         :", db.orders.countDocuments({ order_status: "delivered", order_purchase_timestamp: { $exists: false } }));
print("  retenues (deux dates présentes)            :", nbRetenues);
print("Commandes NON delivered ayant une date de réception (exclues) :",
  db.orders.countDocuments({ order_status: { $ne: "delivered" }, order_delivered_customer_date: { $exists: true } }));
print("Retenues avec date de réception < date d'achat :",
  db.orders.countDocuments({ ...filtreDelai, $expr: { $lt: [ "$order_delivered_customer_date", "$order_purchase_timestamp" ] } }));
print("Retenues sans order_estimated_delivery_date  :",
  db.orders.countDocuments({ ...filtreDelai, order_estimated_delivery_date: { $exists: false } }));

// ---------------------------------------------------------------------------
// Q1. Délai moyen de livraison (jours) par mois d'achat
// délai = (order_delivered_customer_date - order_purchase_timestamp) en jours décimaux
// ---------------------------------------------------------------------------
const q1 = [
  { $match: filtreDelai },
  { $set: { delai_j: { $divide: [ { $subtract: [ "$order_delivered_customer_date", "$order_purchase_timestamp" ] }, JOUR ] } } },
  { $group: {
      _id: { $dateToString: { format: "%Y-%m", date: "$order_purchase_timestamp" } },
      nb_commandes: { $sum: 1 },
      delai_moyen: { $avg: "$delai_j" },
      delai_median: { $median: { input: "$delai_j", method: "approximate" } },
      delai_max: { $max: "$delai_j" }
  } },
  { $sort: { _id: 1 } },
  { $project: { _id: 0, mois: "$_id", nb_commandes: 1,
                delai_moyen_j: { $round: [ "$delai_moyen", 1 ] },
                delai_median_j: { $round: [ "$delai_median", 1 ] },
                delai_max_j: { $round: [ "$delai_max", 1 ] } } }
];
const r1 = db.orders.aggregate(q1).toArray();
show("Q1 — délai moyen de livraison par mois d'achat (" + r1.length + " mois)", r1);
show("Q1 — ensemble de la période", db.orders.aggregate([
  { $match: filtreDelai },
  { $set: { delai_j: { $divide: [ { $subtract: [ "$order_delivered_customer_date", "$order_purchase_timestamp" ] }, JOUR ] } } },
  { $group: { _id: null, nb_commandes: { $sum: 1 }, moyen: { $avg: "$delai_j" },
              median: { $median: { input: "$delai_j", method: "approximate" } } } },
  { $project: { _id: 0, nb_commandes: 1, delai_moyen_j: { $round: [ "$moyen", 2 ] }, delai_median_j: { $round: [ "$median", 2 ] } } }
]).toArray());

// ---------------------------------------------------------------------------
// Q2. Score moyen des avis : livraison à l'heure vs en retard
// - À l'heure : jour de réception <= date estimée. La date estimée n'a pas d'heure (minuit) :
//   on compare au jour près ($dateTrunc), sinon une livraison le jour promis à 10 h serait « en retard ».
// - Anti double comptage : les avis sont d'abord résumés PAR COMMANDE dans le $lookup
//   (moyenne des notes si plusieurs avis), puis on fait la moyenne sur les commandes.
//   Chaque commande pèse donc 1, quel que soit son nombre d'avis. Commandes sans avis exclues.
// ---------------------------------------------------------------------------
const baseQ2 = [
  { $match: { ...filtreDelai, order_estimated_delivery_date: { $type: "date" } } },
  { $lookup: {
      from: "reviews", localField: "order_id", foreignField: "order_id", as: "rv",
      pipeline: [ { $group: { _id: null, score: { $avg: "$review_score" }, nb_avis: { $sum: 1 } } } ]
  } },
  { $match: { rv: { $ne: [] } } },
  { $set: {
      score: { $first: "$rv.score" },
      nb_avis: { $first: "$rv.nb_avis" },
      retard_j: { $dateDiff: { startDate: "$order_estimated_delivery_date",
                               endDate: { $dateTrunc: { date: "$order_delivered_customer_date", unit: "day" } },
                               unit: "day" } }
  } },
  { $set: { livraison: { $cond: [ { $lte: [ "$retard_j", 0 ] }, "à l'heure", "en retard" ] } } }
];
const q2 = [
  ...baseQ2,
  { $group: {
      _id: "$livraison",
      nb_commandes: { $sum: 1 },
      score_moyen: { $avg: "$score" },
      part_1_2_etoiles: { $avg: { $cond: [ { $lte: [ "$score", 2 ] }, 1, 0 ] } },
      part_5_etoiles: { $avg: { $cond: [ { $eq: [ "$score", 5 ] }, 1, 0 ] } },
      cmd_plusieurs_avis: { $sum: { $cond: [ { $gt: [ "$nb_avis", 1 ] }, 1, 0 ] } }
  } },
  { $sort: { _id: 1 } },
  { $project: { _id: 0, livraison: "$_id", nb_commandes: 1, cmd_plusieurs_avis: 1,
                score_moyen: { $round: [ "$score_moyen", 2 ] },
                pct_1_2_etoiles: { $round: [ { $multiply: [ "$part_1_2_etoiles", 100 ] }, 1 ] },
                pct_5_etoiles: { $round: [ { $multiply: [ "$part_5_etoiles", 100 ] }, 1 ] } } }
];
show("Q2 — score moyen selon la ponctualité (1 commande = 1 poids)", db.orders.aggregate(q2).toArray());

// Détail : score selon l'ampleur du retard (en jours par rapport à la date promise)
show("Q2 — score moyen par tranche d'écart à la date promise", db.orders.aggregate([
  ...baseQ2,
  { $bucket: { groupBy: "$retard_j", boundaries: [ -1000, -10, 0, 1, 4, 8, 15, 1000 ], default: "autre",
               output: { nb_commandes: { $sum: 1 }, score_moyen: { $avg: "$score" } } } },
  { $project: { _id: 0, tranche: { $switch: { branches: [
      { case: { $eq: [ "$_id", -1000 ] }, then: "≥ 10 j d'avance" },
      { case: { $eq: [ "$_id", -10 ] },   then: "1 à 9 j d'avance" },
      { case: { $eq: [ "$_id", 0 ] },     then: "le jour promis" },
      { case: { $eq: [ "$_id", 1 ] },     then: "1 à 3 j de retard" },
      { case: { $eq: [ "$_id", 4 ] },     then: "4 à 7 j de retard" },
      { case: { $eq: [ "$_id", 8 ] },     then: "8 à 14 j de retard" },
      { case: { $eq: [ "$_id", 15 ] },    then: "≥ 15 j de retard" } ], default: "$_id" } },
      nb_commandes: 1, score_moyen: { $round: [ "$score_moyen", 2 ] } } }
]).toArray());

// Contrôle du double comptage : moyenne naïve (une ligne par avis, après $unwind)
show("Q2 — contrôle : moyenne NAÏVE par avis (à ne pas utiliser)", db.orders.aggregate([
  { $match: { ...filtreDelai, order_estimated_delivery_date: { $type: "date" } } },
  { $lookup: { from: "reviews", localField: "order_id", foreignField: "order_id", as: "rv" } },
  { $unwind: "$rv" },
  { $set: { en_retard: { $gt: [ { $dateTrunc: { date: "$order_delivered_customer_date", unit: "day" } },
                                 "$order_estimated_delivery_date" ] } } },
  { $group: { _id: "$en_retard", nb_lignes: { $sum: 1 }, commandes: { $addToSet: "$order_id" },
              score_moyen: { $avg: "$rv.review_score" } } },
  { $project: { _id: 0, en_retard: "$_id", nb_lignes: 1, nb_commandes: { $size: "$commandes" },
                score_moyen: { $round: [ "$score_moyen", 3 ] } } }
]).toArray());

// ---------------------------------------------------------------------------
// Éléments pour les limites d'interprétation
// ---------------------------------------------------------------------------
print("\n=== Limites : données ===");
print("Commandes retenues sans aucun avis :",
  db.orders.aggregate([ { $match: filtreDelai },
    { $lookup: { from: "reviews", localField: "order_id", foreignField: "order_id", as: "rv", pipeline: [ { $limit: 1 } ] } },
    { $match: { rv: [] } }, { $count: "n" } ]).toArray()[0]?.n ?? 0);
show("Score moyen des commandes NON livrées (exclues de l'analyse)", db.orders.aggregate([
  { $match: { order_status: { $ne: "delivered" } } },
  { $lookup: { from: "reviews", localField: "order_id", foreignField: "order_id", as: "rv",
               pipeline: [ { $group: { _id: null, score: { $avg: "$review_score" } } } ] } },
  { $match: { rv: { $ne: [] } } },
  { $group: { _id: null, nb_commandes: { $sum: 1 }, score_moyen: { $avg: { $first: "$rv.score" } } } },
  { $project: { _id: 0, nb_commandes: 1, score_moyen: { $round: [ "$score_moyen", 2 ] } } }
]).toArray());
print("Avis créés AVANT la réception de la commande (commandes retenues) :",
  db.orders.aggregate([ { $match: filtreDelai },
    { $lookup: { from: "reviews", localField: "order_id", foreignField: "order_id", as: "rv" } },
    { $unwind: "$rv" },
    { $match: { $expr: { $lt: [ "$rv.review_creation_date",
        { $dateTrunc: { date: "$order_delivered_customer_date", unit: "day" } } ] } } },
    { $count: "n" } ]).toArray()[0]?.n ?? 0);
show("Part des retards par état du client (5 états les plus et les moins en retard, >= 500 commandes)", (() => {
  const r = db.orders.aggregate([
    { $match: { ...filtreDelai, order_estimated_delivery_date: { $type: "date" } } },
    { $lookup: { from: "customers", localField: "customer_id", foreignField: "customer_id", as: "c" } },
    { $group: { _id: { $first: "$c.customer_state" }, n: { $sum: 1 },
                retard: { $avg: { $cond: [ { $gt: [ { $dateTrunc: { date: "$order_delivered_customer_date", unit: "day" } },
                                                     "$order_estimated_delivery_date" ] }, 1, 0 ] } } } },
    { $match: { n: { $gte: 500 } } }, { $sort: { retard: -1 } },
    { $project: { _id: 0, etat: "$_id", nb_commandes: "$n", pct_retard: { $round: [ { $multiply: [ "$retard", 100 ] }, 1 ] } } }
  ]).toArray();
  return [ ...r.slice(0, 5), { etat: "..." }, ...r.slice(-5) ];
})());
