# Dataset Validation Report: `bank.csv`

**Source File:** `data\raw\bank.csv`  
**Engine:** Apache Spark `4.3.0` (PySpark)

---

## 1. Dataset Shape & Schema Verification

- **Total Rows:** `4521`
- **Total Columns:** `17`
- **Expected Columns (17):** `age, job, marital, education, default, balance, housing, loan, contact, day, month, duration, campaign, pdays, previous, poutcome, y`
- **Actual Columns (17):** `age, job, marital, education, default, balance, housing, loan, contact, day, month, duration, campaign, pdays, previous, poutcome, y`
- **Exact Schema Order Match:** `YES`
- **Exact Duplicate Rows:** `0`

---

## 2. Column Profiling (Types, Missing Values & Cardinality)

| # | Column | Inferred Spark Type | Feature Role | Null / Empty Count | Unique Values |
| :--- | :--- | :--- | :--- | ---: | ---: |
| 1 | `age` | `int` | Numerical | 0 | 67 |
| 2 | `job` | `string` | Categorical | 0 | 12 |
| 3 | `marital` | `string` | Categorical | 0 | 3 |
| 4 | `education` | `string` | Categorical | 0 | 4 |
| 5 | `default` | `string` | Categorical | 0 | 2 |
| 6 | `balance` | `int` | Numerical | 0 | 2353 |
| 7 | `housing` | `string` | Categorical | 0 | 2 |
| 8 | `loan` | `string` | Categorical | 0 | 2 |
| 9 | `contact` | `string` | Categorical | 0 | 3 |
| 10 | `day` | `int` | Numerical | 0 | 31 |
| 11 | `month` | `string` | Categorical | 0 | 12 |
| 12 | `duration` | `int` | Numerical | 0 | 875 |
| 13 | `campaign` | `int` | Numerical | 0 | 32 |
| 14 | `pdays` | `int` | Numerical | 0 | 292 |
| 15 | `previous` | `int` | Numerical | 0 | 24 |
| 16 | `poutcome` | `string` | Categorical | 0 | 4 |
| 17 | `y` | `string` | Target | 0 | 2 |

---

## 3. Target Class Distribution (`y`)

| Class (`y`) | Count | Percentage (%) |
| :--- | ---: | ---: |
| `no` | 4000 | 88.48% |
| `yes` | 521 | 11.52% |

> **Note:** The dataset is imbalanced (~88.5% `no` vs ~11.5% `yes`), which will be addressed during Phase 2 modeling (e.g., class weights, stratified splitting, ROC-AUC / PR-AUC metrics).

---

## 4. Numerical Features Statistical Summary

| Statistic | `age` | `balance` | `day` | `duration` | `campaign` | `pdays` | `previous` |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **count** | 4521 | 4521 | 4521 | 4521 | 4521 | 4521 | 4521 |
| **mean** | 41.17 | 1422.66 | 15.92 | 263.96 | 2.79 | 39.77 | 0.54 |
| **stddev** | 10.58 | 3009.64 | 8.25 | 259.86 | 3.11 | 100.12 | 1.69 |
| **min** | 19 | -3313 | 1 | 4 | 1 | -1 | 0 |
| **25%** | 33 | 69 | 9 | 104 | 1 | -1 | 0 |
| **50%** | 39 | 444 | 16 | 185 | 2 | -1 | 0 |
| **75%** | 49 | 1480 | 21 | 329 | 3 | -1 | 0 |
| **max** | 87 | 71188 | 31 | 3025 | 50 | 871 | 25 |

---

## 5. Categorical Features Overview

| Column | `'unknown'` Count | Top Values (Count) |
| :--- | ---: | :--- |
| `job` | 38 | `management` (969), `blue-collar` (946), `technician` (768), `admin.` (478), `services` (417) |
| `marital` | 0 | `married` (2797), `single` (1196), `divorced` (528) |
| `education` | 187 | `secondary` (2306), `tertiary` (1350), `primary` (678), `unknown` (187) |
| `default` | 0 | `no` (4445), `yes` (76) |
| `housing` | 0 | `yes` (2559), `no` (1962) |
| `loan` | 0 | `no` (3830), `yes` (691) |
| `contact` | 1324 | `cellular` (2896), `unknown` (1324), `telephone` (301) |
| `month` | 0 | `may` (1398), `jul` (706), `aug` (633), `jun` (531), `nov` (389) |
| `poutcome` | 3705 | `unknown` (3705), `failure` (490), `other` (197), `success` (129) |
