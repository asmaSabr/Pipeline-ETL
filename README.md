# Pipeline ETL Médaillon — Retail Analytics

## Architecture

MySQL → Sqoop → HDFS (Bronze) → PySpark (Silver) → PySpark (Gold) → Superset

## Technologies utilisées

- Docker
- MySQL 8.0
- Apache Sqoop
- Hadoop 3.2.1 (HDFS)
- Apache Spark 3.1.1 (PySpark)
- Apache Superset 6.0.1

## Architecture Médaillon

- **Bronze** : données brutes extraites depuis MySQL via Sqoop vers HDFS
- **Silver** : données nettoyées et transformées via PySpark
- **Gold** : données agrégées et prêtes pour l'analyse

## Tables Gold produites

| Table | Description |
|---|---|
| avg_order_per_customer | Panier moyen par client |
| best_products | Meilleurs produits |
| category_contribution | Contribution par catégorie |
| product_ranking | Classement des produits |
| revenue_by_category | Revenu par catégorie |
| revenue_by_month | Revenu mensuel |
| revenue_by_state | Revenu par état |
| top_customers | Meilleurs clients |
| top_products | Top produits |
| yoy_growth | Croissance annuelle |
| seasonal_trends | Tendances saisonnières |
| running_total | Cumul du revenu |
| revenue_by_day | Revenu journalier |

## Visualisation Superset

Les données Gold sont exportées vers MySQL puis visualisées dans Apache Superset.

### Charts réalisés

- Revenue par mois (Line Chart)
- Top Clients (Bar Chart)
- Contribution par catégorie (Pie Chart)
- Revenue par état (Bar Chart)
- Top Produits (Bar Chart)
- Panier moyen par client (Bar Chart)
- Revenue par catégorie (Table)

## Screenshots

                                      
**Revenue par mois**<img width="1514" height="1076" alt="image" src="https://github.com/user-attachments/assets/f3a584ba-347c-4cc7-80c1-8730f796315d" />


**Top Clients**<img width="1858" height="1027" alt="image" src="https://github.com/user-attachments/assets/06511567-7e2e-49d3-a022-65966f045281" />

**Contribution par catégorie**<img width="1929" height="950" alt="image" src="https://github.com/user-attachments/assets/73de7226-ee78-4d1e-8b39-153e2b21acd5" />
**Revenue par état**<img width="2019" height="977" alt="image" src="https://github.com/user-attachments/assets/cd1dbbc1-5c81-4213-9f47-46b4e0080584" />
**Top Produits**<img width="2535" height="960" alt="image" src="https://github.com/user-attachments/assets/6a111226-62b5-40e7-b748-196a84265d9d" />
**Panier moyen par client**<img width="1815" height="1191" alt="image" src="https://github.com/user-attachments/assets/ada0c675-2b7a-4c20-a5ce-01a71cebe192" />
**Revenue par catégorie**<img width="2428" height="1107" alt="image" src="https://github.com/user-attachments/assets/b5a890b5-8897-4a0d-be6b-f2b0b9a0c490" />


## Lancement

```bash
docker-compose up -d
```

## Auteur

Asma SABRI — 2026
