# My Results
### My Strategy: Addressing the Malicious-Only Baseline Limitation

The primary objective of this data mining is to uncover hidden relationships between packet metadata, anomaly scores,
and threat indicators to distinguish benign traffic from sophisticated cyberattacks and find possible vectors to automate
Security Operations Center (SOC) triage. I executed three distinct data mining methods (FP-Growth Association-Rule Mining, K-Means Clustering, 
and Random Forest Classification) across two experimental phases:

- **Phase 1 (Initial Malicious-Only Dataset — 4,0000 Records)**: Initial execution on the Kaggle Cybersecurity Attacks
dataset revealed near-zero statistical correlation across all three methods: zero association rules achieved Lift above
1.5 (peaking at 1.0438), K-Means clusters contained an identical ~33.3% uniform split of DDoS, Intrusion, and Malware records
(Silhouette = 0.1363), and Random Forest severity prediction achieved 32.45% accuracy (Macro F1 are 0.3244), equivalent to random chance.
Auditing the feature distributions revealed the cause: the initial dataset contained exclusively malicious traffic on Registered and
Dynamic ports (1024–65535), with zero benign baseline traffic and zero Well-Known service ports (0–1023).

- **Phase 2 (Multi-Source Dataset — 94,768 Records): Because an Intrusion Detection System (IDS) cannot establish
what is anomalous without a baseline of normal network behavior, a second network telemetry dataset (CTDAPD, 54,768 records)
containing both normal baseline flows (31,556 records) and labeled attacks (23,212 records) across Well-Known (22, 80, 443)
and Registered (8800) ports. All continuous features were standardized via Z-score scaling and categorical variables were mapped
to a unified 21-attribute schema.

|Metric / Evaluation Criterion | Phase 1 (40k Dataset) | Phase 2 (94.8K Combined) | Impact|
|---- | ---- | ---- | ----|
|Frequent Itemsets (Support >= 0.5) | 1,087 | 795 | Consolidated patterns|
|Strong Rules (Conf >= 0.70, Lift > 1.5) | 0 (Max Lift 1.04) | 304 (Max Lift 3.04) | Discover actionable rules|
|K-Means Silhouette Score (k = 3) | 0.1363 | 0.2697 | +97.87% cluster separation|
|RF Severity_Level Accuracy | 32.45% (F1 = 0.3244) | 46.27% (F1 = 0.4334) | +13.82% accuracy gain|
|RF Action_Taken Accuracy | ~33.3% (Random) | 61.79% (F1 = 0.5953) | 83.65% recall on Ignored|

This summary comparison illustrates how introducing benign baseline telemetry transformed the model performance across all three data mining patterns.

### Method 1: Association-Rule Mining (FP-Growth)

To combat alert fatigue, FP-Growth was applied to a boolean-encoded transaction matrix comprising discretized continuous indicators (`top-tertile`,  `Anomaly_High` and `Packet_Large`), binary security flags (`Malware_Indicator_Present`, `Alert_Triggered`, `Firewall_Log_Present`, `IDS_Alert_Present`, `Uses_Proxy`), transport protocols, port categories, traffic types, system actions, severity levels, and attack types. In accordance with our methods plan, minimum support was fixed at 0.05 (at least 4,738 records in the combined dataset) and minimum confidence at 0.70, evaluating rule strength via Lift > 1.5.

| **Antecedent Conditions**                     | **Consequent Pattern**          | **Support** | **Confidence** | **Lift** |
| --------------------------------------------- | ------------------------------- | :---------: | :------------: | :------: |
| Port_Well_Known, Action_Blocked               | Attack_Type_Intrusion           |   0.0602    |     0.7769     |  3.0407  |
| Traffic_HTTP, Port_Well_Known, Action_Blocked | Attack_Type_Intrusion           |   0.0536    |     0.7749     |  3.0326  |
| Protocol_TCP, Attack_Normal, IDS_Alert        | Action_Ignored, Port_Well_Known |   0.0802    |     0.9036     |  2.0464  |
| Protocol_TCP, Attack_Normal, Severity_Low     | Action_Ignored, Port_Well_Known |   0.1262    |     0.9022     |  2.0433  |
| Protocol_TCP, Attack_Normal                   | Action_Ignored, Port_Well_Known |   0.2090    |     0.9000     |  2.0383  |
| Attack_Normal                                 | Action_Ignored, Port_Well_Known |   0.2993    |     0.8989     |  2.0357  |

While Phase 1 produced zero rules exceeding Lift > 1.5, Phase 2 yielded 795 frequent `itemsets`, 531 rules with Confidence >= 0.70, and **304 strong rules** meeting both Confidence >= 0.70 and Lift > 1.5:

- **High-Lift Intrusion Signatures (Lift = 3.04):** When traffic targeting a Well-Known port (such as 22, 80, or 443) is blocked by the system (`Port_Category_Well_Known, Action_Taken_Blocked`), there is a 77.69% probability that the event is an `Intrusion` attack (Lift = 3.0407). Adding `Traffic_Type_HTTP` maintains a 77.49% confidence and 3.0326 Lift, capturing web-based SQL injection and brute-force attempts against standard service ports.

- **Benign Baseline Filtering Rules (Lift = 2.04):** Normal TCP connections (`Protocol_TCP, Attack_Type_Normal`) co-occur with `Action_Taken_Ignored` and `Port_Category_Well_Known` with 90.00% confidence and a Lift of 2.0383 (Support = 20.90% of all network traffic), even when an isolated IDS alert is present (Confidence = 90.36%, Lift = 2.0464). This demonstrates that single IDS alerts on standard TCP web ports frequently represent benign baseline noise unless accompanied by elevated anomaly scores or malware indicators.

### Method 2: Clustering (K-Means)

To identify latent behavioral traffic profiles without relying on static signature labels, K-Means clustering was evaluated across $k \in \{3, 4, 5, 6, 7, 8\}$ using Euclidean distance on the unlabeled behavioral features (scaled Anomaly Score, scaled Packet Length, binary security flags, transport protocols, port categories, and traffic types).

| **Cluster Count (k)** | **WCSS (Inertia)** | **Silhouette Score (Phase 2)** | **Silhouette Score (Phase 1)** |
| --------------------- | :----------------: | :----------------------------: | :----------------------------: |
| 3                     |     275,097.16     |             0.2697             |             0.1363             |
| 4                     |     252,009.14     |             0.2183             |             0.1245             |
| 5                     |     234,777.76     |             0.2117             |             0.1134             |
| 6                     |     218,986.80     |             0.1739             |             0.1200             |
| 7                     |     209,187.85     |             0.1461             |             0.1125             |
| 8                     |     203,344.18     |             0.1325             |             0.1206             |

Both the **Elbow Method** and **Silhouette Coefficient** identified $k = 3$ as the optimal cluster partition, achieving a **Silhouette Score** of **0.2697**—nearly double the Phase 1 score of 0.1363. Cross-tabulating the resulting clusters against `Attack_Type` and inspecting the cluster centroids reveals three distinct operational profiles:
![](/images/poster_fig4_elbow_silhouette.png)


| **Feature / Attack Proportion**  | **Cluster 0 (Probing/Flood)** | **Cluster 1 (Web Baseline)** | **Cluster 2 (Volumetric Attack)** |
| -------------------------------- | :---------------------------: | :--------------------------: | :-------------------------------: |
| Anomaly_Score_Scaled (Centroid)  |            +1.175             |            -0.480            |              +0.387               |
| Packet_Length_Scaled (Centroid)  |            -0.484             |            -0.387            |              +1.660               |
| Malware_Indicator_Present        |             0.455             |            0.097             |               0.508               |
| Port_Category_Well_Known         |             0.085             |            0.816             |               0.001               |
| Port_Category_Registered         |             0.712             |            0.150             |               0.757               |
| Traffic_Type_HTTP                |             0.387             |            0.853             |               0.321               |
| Attack_Type: Normal (%)          |             7.38%             |            51.79%            |               0.17%               |
| Attack_Type: Malicious Total (%) |            92.62%             |            48.21%            |              99.83%               |

Unlike Phase 1—where every cluster held an uninformative 33.3% uniform split of attacks—Phase 2 segments network traffic into actionable security zones:
![](/images/poster_fig3_centroid_heatmap.png)

- **Cluster 0 — High-Anomaly Small-Packet Attacks (92.62% Malicious):** Defined by the highest anomaly scores (+1.175 SD), below-average packet sizes (-0.484 SD), elevated malware/alert indicators (~45%–51%), and Registered ports (71.2%). Only 7.38% of records in this cluster are benign, making this profile representative of rapid reconnaissance scans, command-and-control beacons, and compact packet floods.
    
- **Cluster 1 — Standard Web & Service Baseline (51.79% Normal):** Defined by low anomaly scores (-0.480 SD), minimal malware indicators (9.7%), and heavy concentration in Well-Known ports (81.6%), HTTP traffic (85.3%), and TCP (67.6%). While predominantly benign (51.79% Normal), `Intrusion` events account for 21.39% of this cluster, reflecting application-layer attacks (such as SQL injection) that blend into standard HTTP port 80/443 traffic.

- **Cluster 2 — Large-Payload Volumetric Attacks (99.83% Malicious):** Defined by massive packet lengths (+1.660 SD), elevated anomaly scores (+0.387 SD), ~50% malware and proxy presence, and 99.9% non-standard ports (75.7% Registered, 24.2% Dynamic/Private). Virtually every connection in Cluster 2 is malicious (only 0.17% Normal), providing a high-confidence behavioral signature for automated blocking.

### Method 3: Predictive Mining (Random Forest Classification)

To test whether an Intrusion Prevention System (IPS) can predict `Action_Taken` or `Severity_Level` prior to deep packet inspection, two 100-tree Random Forest classifiers (Gini impurity criterion, 70/30 stratified train-test split: 66,337 train / 28,431 test records) were trained strictly on baseline packet-header features (`Packet_Length_Scaled`, `Protocol`, `Port_Category`, `Traffic_Type`).

| **Target & Class**            | **Precision** | **Recall** | **F1-Score** | **Support (Test Set)** |
| ----------------------------- | :-----------: | :--------: | :----------: | :--------------------: |
| Action_Taken: Ignored         |    0.7374     |   0.8365   |    0.7838    |         17,960         |
| Action_Taken: Logged          |    0.3209     |   0.3066   |    0.3136    |         3,959          |
| Action_Taken: Blocked         |    0.3112     |   0.2042   |    0.2466    |         6,512          |
| Action_Taken (Weighted Avg)   |    0.5818     |   0.6179   |    0.5953    |         28,431         |
| Severity_Level: Low           |    0.5399     |   0.7202   |    0.6172    |         13,860         |
| Severity_Level: Medium        |    0.3246     |   0.2057   |    0.2518    |         8,955          |
| Severity_Level: High          |    0.3119     |   0.2372   |    0.2695    |         5,616          |
| Severity_Level (Weighted Avg) |    0.4271     |   0.4627   |    0.4334    |         28,431         |

Evaluating the confusion matrices, False Negative rates, and Gini feature importances yields two central operational conclusions:
![](/images/Pasted image 20261115122523.png)

- **Effective Tier-1 Filtering of Benign Traffic:** When predicting `Action_Taken`, the header-only Random Forest achieves **61.79% accuracy** (Weighted F1 = 0.5953) and identifies `Ignored` (routine/allowed) traffic with **83.65% recall** and **73.74% precision** (F1 = 0.7838). Similarly, when predicting `Severity_Level`, accuracy increases from 32.45% (Phase 1) to **46.27%** (Phase 2), catching **72.02% of `Low` severity traffic** (F1 = 0.6172). Gini importance rankings confirm that while `Packet_Length_Scaled` remains the primary splitter (0.7427), port and protocol metadata now provide 25.71% of the predictive power (`Port_Category_Well_Known` = 0.1519, `Port_Category_Registered` = 0.0458, `Traffic_Type_HTTP` = 0.0377).
![](/images/poster_fig5_rf_importance.png)

**High False Negative Risk on Critical Threats Without Payload Inspection:** Despite strong performance on routine traffic, header-only classification achieves a recall of only **23.72% on `High` severity threats** (missing 4,284 of 5,616 critical events—a **76.28% False Negative rate**) and **20.42% recall on `Blocked` events**. Because sophisticated attacks frequently spoof standard packet lengths and common ports, baseline packet headers alone are insufficient to classify attack severity; a production IPS must combine header pre-filtering with deep payload inspection and post-inspection SIEM metrics (`Anomaly_Score` and `Malware_Indicator_Present`) to prevent critical False Negatives.

### Conclusion

This study investigated how multi-paradigm data mining can transform raw firewall and Intrusion Detection/Prevention System (IDS/IPS) telemetry into automated triage rules and behavioral threat profiles to reduce Security Operations Center (SOC) alert fatigue. Across FP-Growth association-rule mining, K-Means clustering, and Random Forest classification, the most consequential discovery was that intrusion detection models cannot learn reliable decision boundaries from malicious telemetry alone. Initial execution on the 40,000-record Kaggle dataset produced near-random predictive accuracy (32.45% on `Severity_Level`, Macro F1 = 0.3244), uniform cluster distributions (Silhouette = 0.1363), and zero high-lift association rules (maximum Lift = 1.0438) because the dataset contained exclusively attack logs on non-standard ports without benign baseline traffic. Augmenting the telemetry with 54,768 records from the CTDAPD dataset—creating a unified 94,768-record dataset with benign (`Normal`) flows and Well-Known service ports (0–1023)—established the normal baseline needed to separate routine network operations from malicious activity.

With baseline traffic restored, all three data mining paradigms uncovered operationally meaningful patterns. First, FP-Growth association-rule mining expanded from zero to 304 strong rules ($\text{Confidence} \ge 0.70$, $\text{Lift} > 1.5$), demonstrating that blocked traffic targeting Well-Known ports strongly indicates `Intrusion` attempts (77.69% confidence, Lift = 3.0407), whereas routine TCP web traffic on Well-Known ports is safely ignored 90.00% of the time (Lift = 2.0383). Second, K-Means clustering at $k = 3$ nearly doubled cluster cohesion (Silhouette = 0.2697, a 97.87% gain) and segmented traffic into three distinct behavioral zones: high-anomaly, small-packet probing (`Cluster 0`, 92.62% malicious), routine HTTP/TCP web baseline activity (`Cluster 1`, 51.79% normal), and large-payload volumetric attacks on non-standard ports (`Cluster 2`, 99.83% malicious). Third, header-only Random Forest classification achieved 61.79% overall accuracy on `Action_Taken` (Weighted F1 = 0.5953) and filtered out routine `Ignored` flows with 83.65% recall, confirming its utility as a low-latency Tier-1 edge filter; however, its 76.28% False Negative rate on `High` severity threats (23.72% recall) proved that packet headers alone cannot replace deep packet inspection (DPI) and behavioral anomaly scoring for critical threat detection.
