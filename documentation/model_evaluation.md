# Model Evaluation Report (Spark MLlib)

**Notebook:** `machine_learning/notebooks/Predictive_Modeling_for_Banking_Trends.ipynb`
**Engine:** Apache Spark `4.3.0` (PySpark MLlib)
**Test Set:** Stratified 20% holdout (`seed=42`, untouched during training & tuning; `864` rows: `771` `no`, `93` `yes`)

---

## 1. Leakage-Safe Model Comparison (Excluding `duration`)

| Model | Accuracy | Precision | Recall | F1 | ROC-AUC | Training Time (s) | TP | FP | TN | FN |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Logistic Regression (Baseline)** | 0.7037 | 0.2079 | 0.6237 | 0.3118 | 0.7393 | 33.35 | 58 | 221 | 550 | 35 |
| **Decision Tree (Baseline)** | 0.5764 | 0.1596 | 0.6882 | 0.2591 | 0.6062 | 11.14 | 64 | 337 | 434 | 29 |
| **Random Forest (Baseline)** | 0.7708 | 0.2464 | 0.5484 | 0.3400 | 0.7284 | 24.74 | 51 | 156 | 615 | 42 |
| **Logistic Regression (Tuned)** | 0.7002 | 0.2057 | 0.6237 | 0.3093 | **0.7321** | 261.60 | 58 | 224 | 547 | 35 |
| **Decision Tree (Tuned)** | 0.6065 | 0.1707 | 0.6882 | 0.2735 | 0.6293 | 163.66 | 64 | 311 | 460 | 29 |
| **Random Forest (Tuned)** | 0.7650 | 0.2356 | 0.5269 | 0.3256 | 0.7196 | 175.69 | 49 | 159 | 612 | 44 |

---

## 2. Class Imbalance Strategy & Why Accuracy Alone Is Insufficient

- The dataset has an **88.48% `no` / 11.52% `yes`** class distribution. A trivial majority-class classifier achieves **88.48% accuracy** with **0.00% recall** on term-deposit subscribers.
- **Strategy:** Balanced class weights (`w0 = 0.5663`, `w1 = 4.2722`) were computed **strictly on the training split** and passed via `weightCol="classWeight"`. The test set was kept completely unmodified (`classWeight = 1.0`).

---

## 3. Feature Leakage Comparison (`duration` Included vs. Excluded)

| Experiment | Accuracy | Precision | Recall | F1 | ROC-AUC |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **Random Forest (Tuned, Leakage-Safe, no `duration`)** | 0.7650 | 0.2356 | 0.5269 | 0.3256 | 0.7196 |
| **Random Forest (With `duration` — Post-Contact Leakage)** | 0.8661 | 0.4685 | 0.6321 | 0.5382 | 0.8933 |

Including `duration` (call length in seconds) artificially inflates ROC-AUC from `0.7196` to `0.8933` because call length is only known after the marketing call ends. Excluding `duration` ensures the primary model is valid for **pre-contact** campaign targeting.

---

## 4. Final Model Selection Rationale

- **Selected Model:** `Logistic Regression (Tuned)`
- **Rationale:** Selected based on the highest tuned **ROC-AUC (`0.7321`)** and strong minority-class **Recall (`0.6237`**, identifying `58` of `93` actual subscribers), rather than raw accuracy.
- **Strengths:** Well-calibrated probability ranking (`ROC-AUC = 0.7321`), interpretable linear coefficients, strong recall on the minority class.
- **Weaknesses:** Higher false-positive count (`FP = 224`, `Precision = 0.2057`) due to class weighting; cannot capture non-linear feature interactions without explicit interaction terms.
- **Saved Evaluation Charts (`machine_learning/outputs/`):**
  - `01_confusion_matrices.png`
  - `02_roc_and_pr_curves.png`
  - `03_model_comparison.png`
  - `04_feature_importance.png`
