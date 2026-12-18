# Known Environment and Dataset Limitations

1. **Windows `winutils.exe` / `hadoop.dll` (`HADOOP_HOME` Unset):**
   - Native Spark binary `PipelineModel.write()`/`load()` and live Structured Streaming `readStream` checkpointing are blocked on Windows (`NativeIO$Windows.access0`).
   - Both workflows were verified in Linux Docker (`banking-spark:4.3.0-python3.11`): `spark_pipeline_model` (`22` stages) was saved and independently reloaded, `machine_learning/predict_customer.py` loads it directly without retraining, and `streaming/scripts/streaming_processor.py` executed four independent checkpointed queries.
2. **Hadoop and Hive Docker Execution Status:**
   - HDFS `/banking_project/raw/bank.csv` and Hive `banking_data.client_info` (`4,521` rows) are verified in Docker (`bank-namenode`, `bank-datanode`, `bank-hiveserver2`).
   - MapReduce `H1`–`H2` (`cluster_mr1_output.txt`, `cluster_mr2_output.txt`) and Hive `Q1`–`Q9` (`hive_batch_a_results.txt`) completed in Docker; `H3`–`H5` cluster runs and Hive `Q12`–`Q13` await manual Docker re-execution due to YARN/ResourceManager (`0.0.0.0:8032`) and transient Tez DNS (`UnknownHostException: namenode`) issues.
3. **Dataset Schema Constraints (`bank.csv`):**
   - Contains `day` and `month` only—no `year` column (Hive `Q10`–`Q11` YoY trends are blocked).
   - Contains binary `housing` and `loan` (`yes`/`no`) flags—no numeric loan dollar amounts (`balance` is account balance).
   - Contains static marketing records—no original transaction timestamps (`event_timestamp` is simulated for streaming windowing).
4. **Local Spark Execution (`local[*]` / `local[2]`):**
   - All Spark workloads executed on a single host, demonstrating data-parallelism mechanics rather than multi-node cluster scaling.
