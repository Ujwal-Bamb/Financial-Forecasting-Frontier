# Capstone Presentation Outline (15–18 Minutes)

**Project:** Financial Forecasting Frontier: Distributed ML  
**Track:** Almabetter Masters in Data Science — Module 2 Capstone

---

1. **Title & Introduction (1.0 min)** — Project scope, Big Data + ML + Streaming + Parallelism architecture.
2. **Business Problem (1.0 min)** — Term-deposit campaign costs, ~11.52% conversion rate, pre-contact targeting goal.
3. **Dataset Overview (`bank.csv`) (1.0 min)** — 4,521 records, 17 columns, numerical vs. categorical features, target `y`.
4. **Data Quality & Spark EDA (1.5 min)** — 0 nulls, 0 duplicates, `unknown` literals, top conversion drivers (`poutcome=success` 64.34%, `retired` 23.48%, no housing loan 15.34%).
5. **Data Preprocessing & Leakage Prevention (1.0 min)** — Why `duration` is excluded from primary pre-contact models; `pdays == -1` indicator.
6. **ML Methodology & Class Imbalance (1.0 min)** — Spark MLlib Pipeline (`Imputer`, `StringIndexer`, `OneHotEncoder`, `VectorAssembler`, `StandardScaler`), 80/20 stratified split, training-only class weights (`w0=0.5663`, `w1=4.2722`).
7. **Model Comparison & Tuning (1.5 min)** — Logistic Regression vs. Decision Tree vs. Random Forest (Baseline & 3-fold `CrossValidator`).
8. **Evaluation & Hypothesis Testing (1.5 min)** — ROC-AUC, Recall, Precision/F1 trade-offs, leakage comparison (`0.7196` vs `0.8933`), Holm-Bonferroni hypothesis tests.
9. **Structured Streaming Architecture (1.0 min)** — Separate synthetic transaction pipeline (no link to `bank.csv` ML model).
10. **Synthetic Event Generation (1.0 min)** — `generate_transactions.py` (`seed=42`, 60 events, 8 high-value demo events).
11. **Streaming Demonstration & Results (1.0 min)** — Explicit schema, 5-min event-time windows, 2-min watermark, `SYNTHETIC_HIGH_VALUE_DEMO_ALERT`, Windows NativeIO limitation.
12. **Data Parallelism Experiments (1.0 min)** — `repartition()` vs. `coalesce()`, `cache()`/`unpersist()`, physical plan (`explain()`).
13. **Performance Results (1.0 min)** — Median/min/max timings across 5 runs (`0.4136s` cached vs `0.7933s` uncached; `repartition(8)` overhead on 367 KB data).
14. **Technical Challenges & Limitations (1.0 min)** — Windows `winutils.exe` / `NativeIO`, Spark Python worker path spaces, HDFS/Hive Docker status, local `local[*]` scope.
15. **Conclusion & Future Scope (0.5 min)** — Key takeaways, Linux/Docker deployment roadmap.
