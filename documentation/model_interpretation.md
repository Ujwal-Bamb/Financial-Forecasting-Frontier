# Model Interpretation & Banking Insights

**Source:** `machine_learning/outputs/feature_importance.csv`  
**Models Analyzed:** Tuned Random Forest (feature importance) & Tuned Logistic Regression (standardized coefficients)

---

## 1. Top Predictive Features

| Rank | Feature | RF Importance | LR Coefficient (Standardized) | Direction of Association |
| :---: | :--- | ---: | ---: | :--- |
| 1 | `poutcome_ohe_success` | 0.1069 | +0.1511 | Positive (strongest prior-campaign signal) |
| 2 | `balance_imp` | 0.0914 | -0.0147 | Non-linear (tree splits on balance tiers) |
| 3 | `contact_ohe_unknown` | 0.0856 | -0.1839 | Negative (unknown contact channel) |
| 4 | `previous_imp` | 0.0738 | +0.0605 | Positive (prior campaign engagements) |
| 5 | `pdays_clean_imp` | 0.0593 | +0.0363 | Positive (recent prior contact window) |
| 6 | `age_imp` | 0.0573 | +0.0182 | Mildly positive |
| 7 | `contact_ohe_cellular` | 0.0543 | +0.1288 | Positive (cellular outreach) |
| 8 | `poutcome_ohe_unknown` | 0.0511 | -0.0824 | Negative (no prior campaign record) |
| 9 | `was_previously_contacted_imp` | 0.0464 | +0.0824 | Positive |
| 10 | `day_imp` | 0.0385 | -0.0185 | Mildly negative |

---

## 2. Correlation vs. Causation Notice

- All feature importances and Logistic Regression coefficients reflect **statistical association** within historical campaign records—**not causal effects**.
- For example, `contact_ohe_cellular` (`+0.1288`) is associated with higher subscription rates than `contact_ohe_unknown` (`-0.1839`), which may reflect customer reachability or campaign era differences rather than the phone channel itself causing a deposit.

---

## 3. Actionable Banking Marketing Insights

1. **Prioritize Prior-Campaign Responders (`poutcome = success`):** Customers who subscribed in a previous campaign (`64.34%` conversion in EDA) are the highest-propensity segment.
2. **Target Customers Without Active Debt Commitments:** EDA shows customers without housing loans (`15.34%` vs. `8.60%`) or personal loans (`12.48%` vs. `6.22%`) convert at nearly double the rate.
3. **Prefer Direct Cellular Channels & Avoid Over-Contacting:** `cellular` contact has a positive association (`+0.1288`), while excessive repeated calls in the same campaign (`campaign`) show diminishing returns.
4. **Use Probability Ranking for Outreach Queues:** With `ROC-AUC = 0.7321`, ranking customers by `P(yes)` lets campaign teams focus call capacity on the top deciles rather than calling uniformly.
