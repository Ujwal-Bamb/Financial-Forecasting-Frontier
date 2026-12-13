# Exploratory Data Analysis (EDA) Findings

**Notebook:** `spark/notebooks/banking_spark_eda.ipynb`  
**Engine:** Apache Spark `4.3.0` (PySpark)  
**Dataset:** `data/raw/bank.csv` (4,521 rows × 17 columns)  
**Charts Directory:** `spark/outputs/`

---

## 1. Data Quality & Structure

- **Dimensions:** `4,521` rows × `17` columns (`7` numerical, `9` categorical, `1` binary target `y`).
- **Missing Values & Duplicates:** `0` null/empty values and `0` exact duplicate rows.
- **Literal `'unknown'` Categories:** Present in `poutcome` (`3,705` / `81.95%`), `contact` (`1,324` / `29.29%`), `education` (`187` / `4.14%`), and `job` (`38` / `0.84%`).
- **Target Distribution (`y`):**
  - `no`: `4,000` (`88.48%`)
  - `yes`: `521` (`11.52%`)
  - Confirms a **~7.7 : 1 class imbalance**.

---

## 2. Numerical Statistics & Outliers (IQR Method)

| Feature | Mean | Std Dev | Min | Median (50%) | Max | IQR Outliers |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| `age` | 41.17 | 10.58 | 19 | 39 | 87 | 54 (`1.19%`) |
| `balance` | 1,422.66 | 3,009.64 | -3,313 | 444 | 71,188 | 530 (`11.72%`) |
| `day` | 15.92 | 8.25 | 1 | 16 | 31 | 0 (`0.00%`) |
| `duration` | 263.96 | 259.86 | 4 | 185 | 3,025 | 348 (`7.70%`) |
| `campaign` | 2.79 | 3.11 | 1 | 2 | 50 | 318 (`7.03%`) |
| `pdays` | 39.77 | 100.12 | -1 | -1 | 871 | 816 (`18.05%` non-`-1`) |
| `previous` | 0.54 | 1.69 | 0 | 0 | 25 | 816 (`18.05%` `>0`) |

> Note: `pdays = -1` indicates the customer was not previously contacted (`3,705` rows).

---

## 3. Business Questions & Key Findings

1. **Job Categories:** `retired` (`23.48%`, 54/230) and `student` (`22.62%`, 19/84) have the highest subscription rates, while `blue-collar` (`7.29%`, 69/946) and `entrepreneur` (`8.93%`, 15/168) have the lowest.
2. **Age:** Subscribers are slightly older on average (`42.49` years) than non-subscribers (`41.00` years).
3. **Account Balance:** Subscribers have a higher average balance (`1,571.96`) than non-subscribers (`1,403.21`), with heavy right-skewness (`max = 71,188`).
4. **Education Level:** `tertiary` (`14.30%`, 193/1,350) outperforms `secondary` (`10.62%`, 245/2,306) and `primary` (`9.44%`, 64/678).
5. **Marital Status:** `divorced` (`14.58%`) and `single` (`13.96%`) subscribe at higher rates than `married` (`9.90%`).
6. **Housing Loan:** Customers **without** a housing loan subscribe at nearly double the rate (`15.34%`) of those **with** a housing loan (`8.60%`).
7. **Personal Loan:** Customers **without** a personal loan subscribe at double the rate (`12.48%`) of those **with** a personal loan (`6.22%`).
8. **Previous Campaign Outcome (`poutcome`):** Customers with a previous `success` have a **`64.34%`** subscription rate (83/129), compared to `12.86%` for `failure` and `9.10%` for `unknown`.
9. **Monthly Seasonality:** High-rate months include `oct` (`46.25%`), `dec` (`45.00%`), `mar` (`42.86%`), and `sep` (`32.69%`) on smaller call volumes, whereas `may` has the highest call volume (`1,398` contacts) but the lowest conversion rate (`6.65%`).
10. **Campaign Contact Frequency:** Subscribers required fewer campaign contacts on average (`2.27`) than non-subscribers (`2.86`).
11. **Contact Duration (`duration`) — Leakage Warning:** Subscribers had much longer calls (`552.74s` avg) than non-subscribers (`226.35s` avg). However, `duration` is only known **after** the call ends, so it **must be excluded** from pre-contact prediction models.

---

## 4. Saved Visualizations (`spark/outputs/`)

- `01_target_distribution.png`
- `02_categorical_subscription_rates.png`
- `03_loans_and_month_trends.png`
- `04_numerical_vs_target.png`
- `05_numerical_correlation.png`
