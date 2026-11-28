# Predictive Autoscaling Layer for Kubernetes

**Forecast-Driven, Kubernetes-Native Capacity Management Using Time-Series Machine Learning and a Custom Go Operator**

---

| Project Metadata | Details |
| :--- | :--- |
| **Project Title** | Predictive Autoscaling Layer for Kubernetes |
| **Institution** | International Institute of Professional Studies (IIPS), Devi Ahilya Vishwavidyalaya (DAVV) |
| **Academic Term** | Semester VII Project |
| **Project Mentor** | Shraddha Soni Ma'am |
| **Team Member 1** | Sahil Kukreja (Roll No: `IT-2K23-49`) — Kubernetes Infrastructure, CRD & Go Operator |
| **Team Member 2** | Tanay Shukla (Roll No: `IT-2K23-61`) — ML Forecasting Pipeline, Telemetry & Evaluation |
| **Project Duration** | September 10, 2026 – November 28, 2026 |
| **Target Cluster** | Kind (`kind-testcluster` — Multi-Node Local Kubernetes Cluster) |

---

## Table of Contents

- [Executive Summary](#executive-summary)
- [Abstract](#abstract)
- [List of Figures](#list-of-figures)
- [List of Tables](#list-of-tables)
- [1. Introduction](#1-introduction)
  - [1.1. Background & Cloud-Native Autoscaling Context](#11-background--cloud-native-autoscaling-context)
  - [1.2. Problem Statement](#12-problem-statement)
  - [1.3. Motivation](#13-motivation)
  - [1.4. Proposed Solution Overview](#14-proposed-solution-overview)
- [2. System Analysis](#2-system-analysis)
  - [2.1. Existing System vs. Proposed Predictive System](#21-existing-system-vs-proposed-predictive-system)
  - [2.2. Feasibility Study](#22-feasibility-study)
  - [2.3. Functional Requirements](#23-functional-requirements)
  - [2.4. Non-Functional Requirements](#24-non-functional-requirements)
- [3. Project Planning](#3-project-planning)
  - [3.1. Project Scope](#31-project-scope)
  - [3.2. Objectives](#32-objectives)
  - [3.3. Technical Stack](#33-technical-stack)
  - [3.4. Development Methodology](#34-development-methodology)
  - [3.5. Sprint Breakdown](#35-sprint-breakdown)
  - [3.6. Project Phases](#36-project-phases)
  - [3.7. Resource & Role Allocation](#37-resource--role-allocation)
  - [3.8. Risk Management](#38-risk-management)
  - [3.9. Deliverables](#39-deliverables)
- [4. System Design](#4-system-design)
  - [4.1. Architecture Overview](#41-architecture-overview)
  - [4.2. High-Level Component & Data Flow Design](#42-high-level-component--data-flow-design)
  - [4.3. Custom Resource Definition (CRD) & API Contract Design](#43-custom-resource-definition-crd--api-contract-design)
  - [4.4. Time-Series Forecasting & Capacity Calculation Design](#44-time-series-forecasting--capacity-calculation-design)
  - [4.5. Asynchronous Communication & Reconciliation Loop Design](#45-asynchronous-communication--reconciliation-loop-design)
  - [4.6. Container & Kubernetes Deployment Architecture](#46-container--kubernetes-deployment-architecture)
  - [4.7. Security & Safety Guardrail Design Considerations](#47-security--safety-guardrail-design-considerations)
  - [4.8. Scalability & Fault Tolerance](#48-scalability--fault-tolerance)
  - [4.9. System Advantages](#49-system-advantages)
- [5. Software Development Methodology](#5-software-development-methodology)
  - [5.1. Development Approach](#51-development-approach)
  - [5.2. Agile Implementation](#52-agile-implementation)
  - [5.3. Tools & Practices](#53-tools--practices)
  - [5.4. Advantages of Methodology](#54-advantages-of-methodology)
- [6. System Implementation](#6-system-implementation)
  - [6.1. Development Environment & Kind Cluster Setup](#61-development-environment--kind-cluster-setup)
  - [6.2. Metrics Collection & Prometheus Pipeline Implementation](#62-metrics-collection--prometheus-pipeline-implementation)
  - [6.3. Prophet ML Forecasting & Evaluation Implementation](#63-prophet-ml-forecasting--evaluation-implementation)
  - [6.4. FastAPI Service, Locust Manager & Live Control Dashboard Implementation](#64-fastapi-service-locust-manager--live-control-dashboard-implementation)
  - [6.5. Go Kubernetes Operator, CRD & Error Handling Implementation](#65-go-kubernetes-operator-crd--error-handling-implementation)
- [7. System Testing](#7-system-testing)
  - [7.1. Testing Objectives](#71-testing-objectives)
  - [7.2. Test Cases](#72-test-cases)
  - [7.3. Testing Tools](#73-testing-tools)
  - [7.4. Fault-Tolerance, Guardrail & Edge-Case Testing](#74-fault-tolerance-guardrail--edge-case-testing)
- [8. Output Forms & Reports](#8-output-forms--reports)
  - [8.1. Forecast API Response & OpenAPI Output](#81-forecast-api-response--openapi-output)
  - [8.2. Live Control & Telemetry Dashboard Output](#82-live-control--telemetry-dashboard-output)
  - [8.3. Kubernetes Operator Logs & Custom Resource Status](#83-kubernetes-operator-logs--custom-resource-status)
  - [8.4. Error Handling & Warm-up State Outputs](#84-error-handling--warm-up-state-outputs)
  - [8.5. Model Evaluation Reports](#85-model-evaluation-reports)
- [9. Limitations](#9-limitations)
- [10. Conclusion & Future Scope](#10-conclusion--future-scope)
- [11. Bibliography](#11-bibliography)
- [12. Appendices](#12-appendices)

---

## Executive Summary

Modern cloud-native applications deployed on Kubernetes rely heavily on autoscaling to balance service reliability against infrastructure cost. Standard Kubernetes autoscaling—exemplified by the Horizontal Pod Autoscaler (HPA)—is fundamentally **reactive**: it observes resource utilization or request metrics after demand has already increased and only then initiates pod creation. For workloads exhibiting predictable periodicity, such as diurnal traffic waves or scheduled demand surges, reactive scaling introduces a provisioning lag during which pods must be scheduled, pulled, initialized, and marked ready. During that window, applications suffer elevated latency, request queuing, and degraded user experience.

The **Predictive Autoscaling Layer for Kubernetes** addresses this limitation by introducing a proactive, machine-learning-driven scaling control plane built using Kubernetes-native abstractions. Developed between **September 10, 2026 and November 28, 2026** by **Sahil Kukreja (`IT-2K23-49`)** and **Tanay Shukla (`IT-2K23-61`)** under the mentorship of **Shraddha Soni Ma'am** at the **International Institute of Professional Studies (IIPS), DAVV**, the system decouples workload forecasting from cluster actuation across a clean, versioned REST contract:

1. **Observability Layer:** An `nginx:alpine` test workload exposes `stub_status` telemetry scraped by `nginx-prometheus-exporter` (`v1.4.2`) and stored by Prometheus (`v3.5.0`) at 5-second resolution.
2. **Forecasting & Control API Layer:** A Python FastAPI service (`main.py`) queries Prometheus for a 10-minute rolling window of `rate(nginx_http_requests_total[1m])`, fits a **Facebook Prophet** time-series model configured with a 5-minute simulated diurnal Fourier seasonality (`fourier_order=5`), forecasts peak demand 120 seconds ahead with 95% confidence bounds, and computes a capacity-based replica recommendation (`20 RPS/pod`).
3. **Kubernetes Control Plane Layer:** A custom **Go Kubernetes Operator** built with `controller-runtime` watches a `PredictiveAutoscaler` (`pa`) Custom Resource (`autoscaling.minorproject.io/v1alpha1`), polls the FastAPI forecast service, enforces configurable `minReplicas` / `maxReplicas` safety guardrails, scales the target Deployment proactively, and writes status back to the cluster.
4. **Live Telemetry & Interactive Load Testing Layer:** An integrated web dashboard (`static/dashboard.html`) and programmatic `LocustManager` (`locust_manager.py`) allow real-time visualization of actual vs. forecasted RPS, pod fleet status across Kind worker nodes, and live manual or sine-wave traffic injection.

Offline rolling-origin evaluation on a 1-hour Prometheus dataset (`717` samples) demonstrated that Prophet outperformed a persistence baseline across all tested horizons—achieving **MAE of `0.5397`, `0.5356`, and `0.5858` RPS** at `30s`, `60s`, and `120s` horizons respectively, representing **89.75% to 96.17% MAE reduction** compared to persistence (`5.2676`, `9.7106`, and `15.3147` RPS). Live end-to-end demonstrations on a multi-node **Kind** cluster (`kind-testcluster`) verified proactive scale-up and scale-down up to `6` replicas under `102.5+` RPS simulated load with `0` pod restarts.

---

## Abstract

Kubernetes has emerged as the de facto standard for container orchestration, yet its built-in Horizontal Pod Autoscaler (HPA) reacts strictly to past or instantaneous metric thresholds. This reactive paradigm struggles to absorb rising traffic without transient SLA violations caused by container startup and readiness delays. This project presents the design, implementation, and empirical evaluation of a **Predictive Autoscaling Layer for Kubernetes** that forecasts future HTTP request rates and proactively adjusts Deployment replica counts ahead of incoming demand.

The system architecture integrates Prometheus time-series monitoring, a Python-based Facebook Prophet forecasting service exposed over FastAPI, an interactive Locust load orchestration and telemetry dashboard, and a custom Kubernetes Operator written in Go (`controller-runtime`) managing a `PredictiveAutoscaler` Custom Resource Definition (CRD). The forecasting module models periodic workload cycles using additive Fourier seasonality over a sliding 10-minute history sampled every 5 seconds and projects peak demand over a 120-second horizon. A capacity translation policy (`1 replica per 20 RPS`) combined with strict CRD-level minimum/maximum replica guardrails ensures safe and bounded scaling actions.

Evaluated offline against a persistence forecasting baseline over 96 rolling forecast origins, the Prophet model achieved an RMSE of `0.7109` RPS (30s), `0.6949` RPS (60s), and `0.7168` RPS (120s), reducing prediction error by up to **95.72%** relative to persistence on periodic traffic. Furthermore, stress testing with an unscheduled burst dataset (peaking at `91.58` RPS) highlighted the strengths and boundary conditions of periodicity-driven forecasting. Live cluster validation on a multi-node Kind cluster (`kind-testcluster`) confirmed seamless end-to-end closed-loop actuation, demonstrating the viability of ML-assisted predictive scaling in Kubernetes environments.

---

## List of Figures

- **Figure 1:** End-to-End Predictive Autoscaling System Architecture (Section 4.1)
- **Figure 2:** Metric Collection, Forecasting, and Scaling Data Flow (Section 4.2)
- **Figure 3:** Asynchronous Reconciliation & Telemetry Loop Sequence Diagram (Section 4.5)
- **Figure 4:** Kind Cluster (`kind-testcluster`) Multi-Node Deployment Topology (Section 4.6)
- **Figure 5:** `PredictiveAutoscaler` Operator State Machine (Section 6.5)
- **Figure 6:** Live Control & Telemetry Dashboard — KPI Strip, Demand Forecast Chart, and Load Controls (Section 8.2)
- **Figure 7:** Live Control & Telemetry Dashboard — Pods vs. Demand Chart, 6-Pod Kind Fleet, and Operator Status (Section 8.2)
- **Figure 8:** 15-Minute Prometheus History & Chronological Train/Test Split (`evaluate_prophet.py`) (Section 8.5)
- **Figure 9:** 60-Minute Prometheus Sine-Wave Training Dataset with Replica Capacity Thresholds (Section 8.5)
- **Figure 10:** Rolling-Origin Forecast Comparison — Actual vs. Prophet vs. Persistence at 30s, 60s, and 120s Horizons (Section 8.5)
- **Figure 11:** Forecast Error Comparison — MAE and RMSE Across 30s, 60s, and 120s Horizons (Section 8.5)
- **Figure 12:** 10-Minute Sudden Spike Stress Workload (`prometheus_rps_spikes.csv`) and Required Pod Capacity (Section 8.5)

## List of Tables

- **Table 1:** Comparison of Reactive HPA vs. Predictive Autoscaling Layer
- **Table 2:** Functional Requirements (`FR-01` to `FR-13`) and Prototype Coverage
- **Table 3:** Non-Functional Requirements (`NFR-01` to `NFR-10`)
- **Table 4:** Complete Technology Stack Summary
- **Table 5:** Agile Sprint Breakdown (September 10, 2026 – November 28, 2026)
- **Table 6:** Project Phases and Key Milestones
- **Table 7:** Team Role Allocation and Collaboration Contract
- **Table 8:** Risk Register and Mitigation Strategies
- **Table 9:** `PredictiveAutoscaler` CRD Specification (`spec`) and Status (`status`) Schema
- **Table 10:** REST API Endpoints Exposed by the FastAPI ML Service (`main.py`)
- **Table 11:** Prophet Forecasting Model Hyperparameters and Rationale
- **Table 12:** Development Environment & Cluster Prerequisites
- **Table 13:** System Test Cases Matrix
- **Table 14:** Fault-Tolerance & Guardrail Test Scenarios
- **Table 15:** Summary of Collected Prometheus Evaluation Datasets
- **Table 16:** Rolling-Origin Evaluation Results — Prophet vs. Persistence Baseline (`n = 96` Origins per Horizon)
- **Table 17:** Prototype Limitations vs. Initial Project Proposal Scope

---

## 1. Introduction

### 1.1. Background & Cloud-Native Autoscaling Context

Container orchestration platforms such as Kubernetes allow engineering teams to package, schedule, and manage distributed microservices across clusters of compute nodes. One of Kubernetes' flagship capabilities is automated elasticity: dynamically matching allocated compute replicas to incoming application load so that services remain responsive under peak demand without idling over-provisioned resources during quiet periods.

In standard Kubernetes deployments, pod-level elasticity is handled by the **Horizontal Pod Autoscaler (HPA)**. At a fixed synchronization interval (default 15 seconds), the HPA controller queries the Metrics API for observed resource utilization (e.g., average CPU or memory percentage) or custom external metrics, computes a target replica count proportional to the ratio between observed metric values and desired thresholds, and updates the Deployment's `.spec.replicas` field.

While effective for gradual, unpatterned load shifts, this architecture is inherently **backward-looking**. Every scaling decision is triggered *after* the metric has already crossed its threshold—meaning the cluster reacts to workload pressure that has already arrived.

### 1.2. Problem Statement

Reactive autoscaling suffers from an unavoidable **provisioning latency gap** between the onset of a demand surge and the moment newly scaled pods begin serving traffic:

1. **Metric Aggregation Lag:** Exporters and Prometheus scrape intervals, combined with rate-window smoothing (e.g., `rate(...[1m])`), delay the visibility of sudden traffic ramps.
2. **Control-Loop Lag:** The autoscaler only evaluates metrics periodically.
3. **Pod Startup Lag:** Once `.spec.replicas` is incremented, the Kubernetes scheduler must bind the Pod to a node, the kubelet must pull or verify container images, start the runtime, and pass startup/readiness probes before `kube-proxy` routes requests to the new endpoint.
4. **Node Provisioning Lag (in Cloud Clusters):** If existing cluster nodes lack CPU/memory headroom, a cluster autoscaler (such as Karpenter or Cluster Autoscaler) must provision a new VM node, adding tens of seconds to minutes of delay.

For workloads with recurring, recognizable traffic patterns—such as daily morning logins, scheduled batch bursts, cyclic API traffic, or business-hour peaks—waiting for utilization thresholds to breach before scaling causes transient **latency spikes, request queuing, HTTP timeouts, or dropped requests**.

### 1.3. Motivation

Time-series forecasting provides a principled way to close the provisioning latency gap. If historical workload telemetry (such as Requests Per Second) exhibits temporal structure or seasonality, an ML forecasting model can estimate demand 60 to 120 seconds *before* it materializes. Pairing this forecast with a Kubernetes-native Custom Resource Definition (CRD) and Go Operator enables the cluster to pre-warm application replicas ahead of demand while preserving Kubernetes' declarative reconciliation model and safety bounds.

Furthermore, exposing live forecast confidence bands, pod fleet distribution, and interactive load controls in a unified telemetry UI makes the behavior of the ML control loop transparent, auditable, and easy to validate during experimentation.

### 1.4. Proposed Solution Overview

The proposed and implemented **Predictive Autoscaling Layer for Kubernetes** introduces a modular pipeline bridging observability, machine learning, and Kubernetes control logic:

- **Application & Metrics Pipeline:** An `nginx:alpine` Deployment (`test-app`) serves HTTP traffic and exposes `/stub_status` on port `8080`. An `nginx-prometheus-exporter` pod translates status counters into Prometheus metrics scraped every `5s` by Prometheus (`v3.5.0`).
- **ML Forecasting API:** A Python FastAPI service (`main.py` & `data_pipeline.py`) queries Prometheus for the trailing `600s` (10 minutes) of `rate(nginx_http_requests_total[1m])`, fits a **Facebook Prophet** model with custom additive seasonality, predicts peak demand over the next `120s`, and calculates `recommended_replicas = max(1, ceil(predicted_demand / 20))`.
- **Kubernetes Operator:** A Go operator (`operator/controllers/controller.go`) built with `sigs.k8s.io/controller-runtime` watches `PredictiveAutoscaler` resources (`autoscaling.minorproject.io/v1alpha1`), queries the FastAPI endpoint at `pollIntervalSeconds`, clamps the recommendation between `minReplicas` and `maxReplicas`, patches the target Deployment's replica count proactively, and updates the custom resource's `.status`.
- **Interactive Dashboard & Load Simulation:** A browser-based live control and telemetry dashboard (`static/dashboard.html`) paired with `LocustManager` (`locust_manager.py`) and `k8s_status.py` visualizes real-time RPS, Prophet predictions, pod capacity, cluster pods, and operator health while allowing one-click manual, preset, or sine-wave load generation via Locust.

---

## 2. System Analysis

### 2.1. Existing System vs. Proposed Predictive System

| Dimension | Existing Reactive System (Kubernetes HPA) | Proposed Predictive Autoscaling Layer |
| :--- | :--- | :--- |
| **Trigger Mechanism** | Threshold breach on current/past CPU, memory, or custom metrics | Time-series forecast of future RPS (`+120s` horizon) |
| **Scaling Timing** | Post-demand (after load has already increased) | Pre-demand (proactive scale-up prior to peak arrival) |
| **Primary Signal** | Instantaneous resource utilization (`metrics-server`) | Historical HTTP request rate (`rate(nginx_http_requests_total[1m])`) |
| **Uncertainty Awareness** | None (point-in-time metric comparison) | 95% confidence interval (`yhat_lower`, `yhat_upper`) surfaced in API & UI |
| **Configuration Model** | `HorizontalPodAutoscaler` (`autoscaling/v2`) | Custom `PredictiveAutoscaler` CRD (`autoscaling.minorproject.io/v1alpha1`) |
| **Observability** | `kubectl describe hpa` & raw metrics | Custom Resource `.status`, structured Zap logs, and Live Web Dashboard |
| **Vulnerability** | Cold-start lag during predictable traffic ramps | Sensitivity to unscheduled non-periodic spikes (requires fallback/hybrid HPA) |

*Table 1: Comparison of Reactive HPA vs. Predictive Autoscaling Layer.*

### 2.2. Feasibility Study

1. **Technical Feasibility:** All core technologies—Kubernetes (`Kind`), Go (`controller-runtime` `v0.19.0`), Python `3.11`, FastAPI, Facebook Prophet, Prometheus `v3.5.0`, and Locust—are mature, open-source, and interoperate via standard HTTP/JSON and Kubernetes REST APIs. Multi-node local simulation via Kind accurately exercises Pod scheduling across distinct worker nodes (`testcluster-worker` and `testcluster-worker2`) on a single developer workstation.
2. **Operational Feasibility:** By packaging the Kubernetes controller as a lightweight Go binary (`manager.exe` or distroless container image) and isolating the ML workload in a standalone Python FastAPI service, both teams can develop, test, and restart components independently without disrupting the underlying cluster.
3. **Economic Feasibility:** The entire stack runs locally using open-source tooling (Docker, Kind, Prometheus, Python, Go) with zero cloud billing required during development and validation, while remaining container-ready for future cloud clusters (e.g., AWS EKS).

### 2.3. Functional Requirements

The initial project proposal defined 13 functional requirements (`FR-01` through `FR-13`). Table 2 maps each requirement to its realization in the current prototype.

| ID | Requirement Name | Description | Implementation Status |
| :--- | :--- | :--- | :--- |
| **FR-01** | Metric Collection | Collect historical workload metrics from Prometheus for configured workloads. | **Implemented** (`data_pipeline.py`, `prometheus.yaml`) |
| **FR-02** | Metric Preparation | Clean, transform, and aggregate time-series data into Prophet's `(ds, y)` schema. | **Implemented** (`_query_prometheus_range`) |
| **FR-03** | Forecast Generation | Generate a forecast for a configurable future time window (`120s`). | **Implemented** (`_fit_and_predict`, `FORECAST_HORIZON`) |
| **FR-04** | Periodic Model Retraining | Retrain dynamically using newly collected sliding-window Prometheus history. | **Implemented** (re-fits on trailing 10-min window with 10s cache TTL) |
| **FR-05** | Confidence-Aware Decisions | Compute and expose 95% forecast confidence intervals (`yhat_lower`, `yhat_upper`). | **Partially Implemented** (computed, exposed in API/UI; scaling uses `yhat` peak) |
| **FR-06** | Replica Recommendation | Estimate required replicas subject to capacity heuristic (`20 RPS/pod`) and bounds. | **Implemented** (`main.py`, `controller.go`) |
| **FR-07** | Kubernetes Integration | Communicate with the Kubernetes API and apply scaling actions to Deployments. | **Implemented** (`controller-runtime` `Client.Update`) |
| **FR-08** | HPA Coordination | Coordinate predictive scaling with native HPA to prevent thrashing. | **Planned / Future Scope** (currently direct Deployment scaling) |
| **FR-09** | Node Pre-Warming | Support proactive node capacity preparation via Karpenter. | **Planned / Future Scope** (deferred to cloud deployment) |
| **FR-10** | Automatic Recovery | Fall back safely when predictions are unavailable or invalid. | **Implemented** (operator retains current replicas & requeues on error) |
| **FR-11** | Safety Limits | Enforce `minReplicas` and `maxReplicas` guardrails on every reconcile. | **Implemented** (`controller.go` lines 85–92 & `main.py` `_compute_replicas`) |
| **FR-12** | Observability | Expose prediction decisions, scaling actions, confidence bounds, and errors. | **Implemented** (CR `.status`, Zap logs, `dashboard.html`) |
| **FR-13** | Kubernetes-Native Config | Provide a CRD for target workload, prediction URL, limits, and poll interval. | **Implemented** (`operator/config/crd.yaml`, `scaler.yaml`) |

*Table 2: Functional Requirements (`FR-01` to `FR-13`) and Prototype Coverage.*

### 2.4. Non-Functional Requirements

| ID | Category | Requirement Specification |
| :--- | :--- | :--- |
| **NFR-01** | **Reliability** | Continue operating safely without crashing if Prometheus is unreachable, sample counts are below `MIN_OBSERVATIONS` (`60`), or the ML service times out (`5s` HTTP timeout in Go operator). |
| **NFR-02** | **Safety** | Never scale outside configured `[minReplicas, maxReplicas]` bounds (`1` to `10` in default config); reject negative or invalid user inputs via OpenAPI/Pydantic & OpenAPIV3 CRD schemas. |
| **NFR-03** | **Performance** | Complete Prometheus fetch + Prophet fit + forecast within seconds, assisted by a `10s` forecast cache (`FORECAST_CACHE_TTL`) and `15s`–`30s` operator polling ahead of the `120s` horizon. |
| **NFR-04** | **Scalability** | Support multiple `PredictiveAutoscaler` custom resources and parameterized `/api/v1/forecast/{workload_name}` paths without changing operator code. |
| **NFR-05** | **Availability** | Support Kubernetes controller leader election (`--leader-elect` with lock ID `predictive-autoscaler-lock.minorproject.io`) and `/healthz` + `/readyz` probes. |
| **NFR-06** | **Observability** | Surface pipeline stage health, live RPS charts, pod fleet node placement, and human-readable CR status messages. |
| **NFR-07** | **Security** | Package the operator using a non-root distroless base image (`USER 65532:65532` in `operator/Dockerfile`) and enforce strict CRD schema validation. |
| **NFR-08** | **Maintainability** | Decouple the Python ML service from the Go Kubernetes control plane via a clean HTTP/JSON contract (`ForecastResponse`), enabling independent upgrades and testing. |
| **NFR-09** | **Cost Efficiency** | Scale down proactively when predicted demand drops, preventing idle pod over-provisioning. |
| **NFR-10** | **Extensibility** | Keep the forecasting module model-agnostic behind `train_and_forecast()` so Prophet can later be swapped or benchmarked against LSTM, SARIMA, or LightGBM. |

*Table 3: Non-Functional Requirements (`NFR-01` to `NFR-10`).*

---

## 3. Project Planning

### 3.1. Project Scope

**In-Scope (Implemented Semester VII Prototype):**
- Single-workload HTTP request-rate forecasting (`test-app` running `nginx:alpine`) inside a multi-node local Kubernetes cluster (**Kind** `kind-testcluster`).
- Prometheus + `nginx-prometheus-exporter` metrics scraping pipeline at 5-second intervals.
- Python Prophet forecasting pipeline with 10-minute lookback, 5-minute diurnal seasonality, 120-second horizon, and `20 RPS/pod` capacity mapping.
- Offline rolling-origin evaluation framework (`evaluate_model.py`, `evaluate_prophet.py`) benchmarking Prophet against a Persistence baseline on sine-wave traffic, plus burst traffic dataset analysis (`prometheus_rps_spikes.csv`).
- FastAPI prediction & telemetry service (`main.py`) with interactive Locust load control (`locust_manager.py`), Kubernetes status inspection (`k8s_status.py`), and a real-time web dashboard (`static/dashboard.html`).
- Go Kubernetes Operator (`operator/`) with `PredictiveAutoscaler` CRD (`autoscaling.minorproject.io/v1alpha1`), reconciliation loop, replica guardrails, and Docker build support.

**Out-of-Scope / Future Production Extensions (Identified in Initial Proposal):**
- Active HPA coexistence/ownership handoff logic.
- Karpenter node pre-warming integration on AWS EKS.
- Multi-metric forecasting (combining CPU, memory, latency, and external business calendar regressors).
- Automated Helm chart packaging and in-cluster deployment of the Python ML service.

### 3.2. Objectives

1. Eliminate reactive autoscaling lag for periodic workloads by predicting incoming HTTP demand 120 seconds in advance.
2. Design and implement a clean, Kubernetes-native `PredictiveAutoscaler` CRD and Go reconciliation controller.
3. Build an automated Prometheus-to-Prophet data pipeline and validate forecasting accuracy quantitatively using MAE and RMSE against a persistence baseline.
4. Provide an interactive web-based observability and load-testing dashboard for live mentor demonstration on a multi-node Kind cluster.
5. Document system behavior honestly, including edge-case performance under unscheduled sudden traffic spikes.

### 3.3. Technical Stack

| Layer | Technology | Version / Image | Purpose |
| :--- | :--- | :--- | :--- |
| **Cluster & Orchestration** | Kubernetes (Kind) | `kind-testcluster` (k8s `v0.31.0` APIs) | Multi-node local cluster (`control-plane`, `worker`, `worker2`) |
| **Kubernetes Operator** | Go + `controller-runtime` | Go `1.27.2`, `controller-runtime v0.19.0` | Custom controller, reconciliation loop, CRD management |
| **Workload** | Nginx | `nginx:alpine` | Target HTTP microservice with `/stub_status` metrics |
| **Metrics Exporter** | Nginx Prometheus Exporter | `nginx/nginx-prometheus-exporter:1.4.2` | Exports Nginx stub status counters on port `9113` |
| **Monitoring / TSDB** | Prometheus | `prom/prometheus:v3.5.0` | Scrapes and stores RPS time-series every `5s` |
| **ML Forecasting** | Python + Facebook Prophet | Python `3.11.8`, `prophet`, `pandas`, `scikit-learn` | Time-series modeling, seasonal forecasting, MAE/RMSE eval |
| **API & Dashboard Backend** | FastAPI + Uvicorn + Pydantic | `fastapi`, `uvicorn[standard]`, `pydantic` | REST endpoints, background sampler, static UI host |
| **Frontend Telemetry UI** | HTML5 + CSS3 + Vanilla JS + Canvas | `static/dashboard.html` | Real-time KPI cards, forecast/pod charts, Locust controls |
| **Load Generation** | Locust | `locust` (`locust_script.py`, `locust_spike.py`) | Manual, sine-wave, and sudden-spike HTTP traffic simulation |
| **Containerization** | Docker | `golang:1.27`, `gcr.io/distroless/static:nonroot` | Multi-stage minimal operator container image |

*Table 4: Complete Technology Stack Summary.*

### 3.4. Development Methodology

The project followed an **Iterative & Incremental Agile Methodology** over an 11.5-week academic window (**September 10, 2026 – November 28, 2026**). In Agile software engineering, a **sprint** is a fixed-length, time-boxed development cycle (typically two weeks) during which a team plans, builds, integrates, and verifies a potentially shippable increment of the system. Structuring the project into time-boxed sprints allowed the two tracks—**ML Forecasting (Tanay)** and **Kubernetes Operator & Infrastructure (Sahil)**—to progress in parallel while converging at defined integration checkpoints.

### 3.5. Sprint Breakdown

| Sprint | Duration | Primary Focus | Key Outcomes |
| :--- | :--- | :--- | :--- |
| **Sprint 1** | Sep 10 – Sep 23, 2026 | Requirements, System Design & Initial Pipeline | Project proposal finalized; Prometheus scraping verified (`prometheus_test.py`); initial `data_pipeline.py` and dummy API endpoint committed (`c6955e0`). |
| **Sprint 2** | Sep 24 – Oct 07, 2026 | Data Collection & Traffic Simulation | Deployed Nginx + Exporter + Prometheus manifests; authored `locust_script.py` (5-min diurnal wave) & `locust_spike.py`; built collection scripts (`collect_training_data.py`, `collect_spike_data.py`). |
| **Sprint 3** | Oct 08 – Oct 21, 2026 | Prophet Modeling & Rolling-Origin Evaluation | Tuned Prophet `simulated_diurnal` seasonality (`fourier_order=5`); executed 15-min & 60-min evaluations (`evaluate_prophet.py`, `evaluate_model.py`) vs. persistence baseline. |
| **Sprint 4** | Oct 22 – Nov 04, 2026 | Go Operator, CRD & End-to-End Integration | Implemented `PredictiveAutoscaler` CRD (`types.go`, `crd.yaml`), Go reconciler (`controller.go`), and live FastAPI forecast integration (`aeb1c13`, `5829f78`, `700b812`). |
| **Sprint 5** | Nov 05 – Nov 18, 2026 | Live Control Dashboard & Locust Orchestration | Built `static/dashboard.html`, `locust_manager.py`, `k8s_status.py`, and background telemetry sampler in `main.py` (`1d81b5d`). |
| **Hardening & Demo** | Nov 19 – Nov 28, 2026 | Multi-Node Kind Validation & Documentation | Integrated PR #2 (`e92ad0e`), ran live Kind multi-node scaling demos (`6` pods across 2 worker nodes), and compiled final documentation. |

*Table 5: Agile Sprint Breakdown (September 10, 2026 – November 28, 2026).*

### 3.6. Project Phases

| Phase | Timeline | Objectives & Exit Criteria |
| :--- | :--- | :--- |
| **Phase 1: Problem Definition & Architecture** | Sep 10 – Sep 23, 2026 | Mentor review of proposal; define `FR`/`NFR` baseline and JSON API contract between ML service and Operator. |
| **Phase 2: Observability & ML Prototyping** | Sep 24 – Oct 21, 2026 | Prometheus collecting `rate(nginx_http_requests_total[1m])`; Prophet trained and beating persistence MAE/RMSE. |
| **Phase 3: Kubernetes Operator & Control Loop** | Oct 22 – Nov 04, 2026 | `PredictiveAutoscaler` CRD installed; Go controller proactively scaling `test-app` replicas in Kubernetes. |
| **Phase 4: Telemetry UI, Testing & Delivery** | Nov 05 – Nov 28, 2026 | Interactive dashboard controlling Locust and visualizing live Kind cluster pods; complete report & demo readiness. |

*Table 6: Project Phases and Key Milestones.*

### 3.7. Resource & Role Allocation

| Team Member | Roll Number | Designated Role | Core Responsibilities |
| :--- | :--- | :--- | :--- |
| **Sahil Kukreja** | `IT-2K23-49` | Kubernetes / Infrastructure & Operator | Kind cluster setup; `PredictiveAutoscaler` CRD & Go types (`types.go`); `controller-runtime` reconciliation loop (`controller.go`); `manager` entrypoint & Dockerfile; Kubernetes manifests; live dashboard & `k8s_status.py` integration. |
| **Tanay Shukla** | `IT-2K23-61` | Machine Learning / Forecasting | Prometheus metric ingestion (`data_pipeline.py`); Locust traffic shapes (`locust_script.py`, `locust_spike.py`); Prophet seasonality modeling; rolling-origin evaluation (`evaluate_model.py`); FastAPI prediction endpoints (`main.py`). |
| **Shraddha Soni Ma'am** | Faculty | Project Mentor | Architectural review, milestone evaluation, and academic guidance at IIPS, DAVV. |

*Table 7: Team Role Allocation and Collaboration Contract.*

### 3.8. Risk Management

| Risk ID | Risk Description | Likelihood | Impact | Mitigation Strategy Implemented |
| :--- | :--- | :--- | :--- | :--- |
| **R-01** | ML service outage or timeout crashes the Kubernetes controller | Medium | High | `fetchForecast()` enforces a `5s` HTTP client timeout; on error, the operator logs a warning, updates CR `.status.message`, preserves current replicas, and requeues after `10s`. |
| **R-02** | Prophet produces extreme or negative predictions causing runaway pod scaling | Medium | High | Lower-bound clamping at `0.0` RPS in Python + strict `[minReplicas, maxReplicas]` clamping (`1`–`10`) in both `main.py` and `controller.go`. |
| **R-03** | Port conflicts on local Windows host (`8080`, `8082`, `8083`, `8089`, `9090`) | High | Medium | Assigned dedicated non-conflicting ports (`8000` FastAPI, `8082` Nginx, `8083` Operator metrics, `8089` Locust, `9090` Prometheus) documented in setup guides. |
| **R-04** | Insufficient historical samples at startup causes Prophet fitting failure | High | Medium | Added `MIN_OBSERVATIONS = 60` check; dashboard reports warm-up progress (`Warming up Prophet (X/60 samples)`) and falls back to current RPS until ready. |
| **R-05** | Unscheduled sudden traffic spikes violate diurnal periodicity assumptions | Medium | High | Captured dedicated `prometheus_rps_spikes.csv` stress test and documented confidence/hybrid HPA fallback as an essential production safeguard. |

*Table 8: Risk Register and Mitigation Strategies.*

### 3.9. Deliverables

1. **Source Code Repository:** Python ML & FastAPI service, Locust load scripts, Kubernetes manifests, Go operator source (`operator/`), and interactive dashboard (`static/dashboard.html`).
2. **Custom Resource Definition & Sample Configs:** `crd.yaml`, `demo_app.yaml`, `scaler.yaml`, `prometheus.yaml`, `nginx-exporter.yaml`.
3. **Evaluation Datasets & Benchmark Scripts:** `evaluate_model.py`, `evaluate_prophet.py`, and recorded CSV datasets (`prometheus_rps_history.csv`, `prometheus_rps_training.csv`, `prometheus_rps_spikes.csv`, `model_comparison_results.csv`).
4. **Technical Documentation & Live Demonstration:** Comprehensive Markdown documentation (`PROJECT_DOCUMENTATION.md`) with visual figures and live Kind cluster demonstration.

---

## 4. System Design

### 4.1. Architecture Overview

The system employs a **decoupled three-tier control architecture**:

1. **Data & Workload Plane (Inside Kind Cluster):** Runs the target `test-app` Nginx Deployment, `nginx-status` headless/ClusterIP routing, `nginx-prometheus-exporter`, and Prometheus server.
2. **Intelligence & Telemetry Plane (Python FastAPI Host Process):** Pulls Prometheus time-series data, trains and caches Prophet forecasts, computes replica recommendations, orchestrates Locust load tests, and serves the live control dashboard.
3. **Actuation & Control Plane (Go Kubernetes Operator):** Runs the `controller-runtime` manager, watches `PredictiveAutoscaler` resources, polls the intelligence plane over HTTP, enforces safety bounds, and mutates Kubernetes Deployment specs via the Kubernetes API Server.

```mermaid
flowchart TD
    subgraph User_And_UI["User & Interactive Control"]
        UI["Live Telemetry Dashboard<br/>(static/dashboard.html :8000)"]
        LocustMgr["LocustManager<br/>(locust_manager.py)"]
        Locust["Locust Load Generator<br/>(:8089)"]
    end

    subgraph Kind_Cluster["Kind Multi-Node Cluster (kind-testcluster)"]
        NginxSvc["Service: test-app (:80)"]
        NginxPods["Deployment: test-app<br/>nginx:alpine (:80 & :8080/stub_status)"]
        StatusSvc["Service: nginx-status (:8080)"]
        Exporter["nginx-prometheus-exporter (:9113)"]
        Prom["Prometheus v3.5.0 (:9090)<br/>scrape_interval: 5s"]
        CRD["CRD: PredictiveAutoscaler<br/>(test-app-scaler)"]
    end

    subgraph ML_Plane["Python Forecasting & API Service (:8000)"]
        FastAPI["FastAPI Service (main.py)"]
        Pipeline["Data Pipeline & Cache<br/>(data_pipeline.py)"]
        Prophet["Prophet Model<br/>(5m Diurnal Seasonality, +120s)"]
        K8sPoll["K8s Status Inspector<br/>(k8s_status.py / kubectl)"]
    end

    subgraph Go_Operator["Go Kubernetes Operator"]
        Reconciler["PredictiveAutoscalerReconciler<br/>(controller.go)"]
    end

    UI -->|REST Control| FastAPI
    FastAPI --> LocustMgr
    LocustMgr -->|HTTP /swarm| Locust
    Locust -->|HTTP GET /| NginxSvc
    NginxSvc --> NginxPods
    NginxPods --> StatusSvc
    StatusSvc --> Exporter
    Exporter -->|/metrics| Prom
    Prom -->|PromQL query_range| Pipeline
    Pipeline --> Prophet
    Prophet --> FastAPI
    FastAPI --> K8sPoll
    K8sPoll -->|kubectl get| Kind_Cluster
    Reconciler -->|GET /api/v1/forecast/test-app| FastAPI
    Reconciler -->|Watch Spec & Update Status| CRD
    Reconciler -->|Scale spec.replicas| NginxPods
```
*Figure 1: End-to-End Predictive Autoscaling System Architecture.*

### 4.2. High-Level Component & Data Flow Design

Each control cycle transforms raw HTTP traffic into proactive cluster capacity through nine deterministic stages:

1. **Traffic Generation:** Locust virtual users send `HTTP GET /` requests to `http://localhost:8082` (port-forwarded to `svc/test-app:80`).
2. **Workload Counter Update:** Nginx handles requests on port `80` and updates internal counters exposed via `/stub_status` on port `8080`.
3. **Metric Translation:** `nginx-prometheus-exporter` scrapes `http://nginx-status:8080/stub_status` and exposes `nginx_http_requests_total` on port `9113`.
4. **Time-Series Storage:** Prometheus scrapes `nginx-exporter:9113` every `5s` and stores monotonic request counter samples in its TSDB.
5. **PromQL Aggregation:** `data_pipeline.py` executes `rate(nginx_http_requests_total[1m])` via `/api/v1/query_range` across the past `600s` at `5s` steps.
6. **Time-Series Forecasting:** If at least `60` observations exist, Prophet fits the 10-minute window and predicts `120` future 1-second steps (`yhat`, `yhat_lower`, `yhat_upper`).
7. **Peak Capacity Translation:** The maximum predicted `yhat` across the 120s window is divided by `CAPACITY_PER_POD = 20` and rounded up via `ceil(...)`.
8. **Guardrail Clamping & Scaling:** The Go Operator retrieves the JSON forecast, clamps `recommended_replicas` within `[minReplicas, maxReplicas]`, and updates `Deployment.spec.replicas` if it differs from the current spec.
9. **Pod Reconciliation:** Kubernetes Scheduler places new pods across `testcluster-worker` and `testcluster-worker2` (or terminates excess pods on scale-down).

```mermaid
flowchart LR
    A["HTTP Requests<br/>(Locust)"] --> B["Nginx Counter<br/>nginx_http_requests_total"]
    B --> C["PromQL Rate<br/>rate(...[1m]) every 5s"]
    C --> D["Prophet Fit<br/>600s Window -> +120s"]
    D --> E["Peak Demand<br/>max(yhat)"]
    E --> F["Replica Formula<br/>ceil(Peak / 20)"]
    F --> G["CRD Clamp<br/>[minReplicas, maxReplicas]"]
    G --> H["K8s Deployment<br/>spec.replicas"]
```
*Figure 2: Metric Collection, Forecasting, and Scaling Data Flow.*

### 4.3. Custom Resource Definition (CRD) & API Contract Design

To keep the Kubernetes control plane clean and declarative, configuration and live state are modeled through a custom API resource: `PredictiveAutoscaler` (`kind: PredictiveAutoscaler`, `plural: predictiveautoscalers`, short name: `pa`) under API group `autoscaling.minorproject.io/v1alpha1`.

| Section | Field Name | Type | Required | Default / Constraints | Description |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Spec** | `targetDeployment` | `string` | Yes | — | Name of the Kubernetes Deployment to scale |
| **Spec** | `predictionURL` | `string` | Yes | — | Full HTTP URL of the FastAPI forecast endpoint |
| **Spec** | `minReplicas` | `int32` | Yes | `>= 1` | Lower safety guardrail for pod replicas |
| **Spec** | `maxReplicas` | `int32` | Yes | `>= 1` | Upper safety guardrail for pod replicas |
| **Spec** | `pollIntervalSeconds` | `int32` | No | `30` (`15` in `scaler.yaml`) | Frequency in seconds to query the ML service |
| **Status** | `currentReplicas` | `int32` | — | Read-only subresource | Current observed replicas from `deployment.Status.Replicas` |
| **Status** | `desiredReplicas` | `int32` | — | Read-only subresource | Last clamped target replica count |
| **Status** | `lastPredictedDemand` | `float64` | — | Read-only subresource | Most recent predicted RPS from the ML service |
| **Status** | `lastScaleTime` | `metav1.Time` | — | Read-only subresource | Timestamp of the last Deployment replica mutation |
| **Status** | `message` | `string` | — | Read-only subresource | Human-readable health, error, or scaling summary |

*Table 9: `PredictiveAutoscaler` CRD Specification (`spec`) and Status (`status`) Schema.*

The collaboration boundary between the Python ML service and the Go Operator is defined by a strict REST/JSON contract (`ForecastResponse` in `main.py` and `controller.go`), supplemented by dashboard and Locust orchestration endpoints in `main.py`:

| Method & Path | Consumer | Purpose |
| :--- | :--- | :--- |
| `GET /` | Web Browser | Serves `static/dashboard.html` live control & telemetry UI |
| `GET /api/v1/forecast/{workload_name}` | Go Operator / Swagger | Trains/predicts with Prophet and returns `ForecastResponse` JSON |
| `GET /api/v1/dashboard/state?workload=...` | Dashboard UI (every `2s`) | Aggregates Prometheus history, cached Prophet curve, K8s fleet, Locust stats, and 240-point timeline |
| `GET /api/v1/locust/status` | Dashboard UI | Returns Locust process reachability, mode, virtual users, RPS, and latency |
| `POST /api/v1/locust/launch` | Dashboard UI | Launches managed Locust web engine on `:8089` or attaches to external instance |
| `POST /api/v1/locust/scale` | Dashboard UI | Sets exact virtual user count (`0`–`1000`) and spawn rate (`1`–`200`) |
| `POST /api/v1/locust/adjust` | Dashboard UI | Adjusts user count relatively (`delta` in `[-500, 500]`) |
| `POST /api/v1/locust/stop` | Dashboard UI | Stops active Locust swarm (`0` users) |
| `POST /api/v1/locust/mode` | Dashboard UI | Switches between `manual` and `sine_wave` automated traffic generation |

*Table 10: REST API Endpoints Exposed by the FastAPI ML Service (`main.py`).*

### 4.4. Time-Series Forecasting & Capacity Calculation Design

#### Prophet Additive Formulation
Facebook Prophet decomposes a time series $y(t)$ into trend, seasonality, and error terms:

$$y(t) = g(t) + s(t) + \varepsilon_t$$

Where:
- $g(t)$ models non-periodic piecewise linear trend over the 10-minute lookback window.
- $s(t)$ models periodic traffic cycles using a truncated Fourier series:

$$s(t) = \sum_{n=1}^{N} \left( a_n \cos\left(\frac{2\pi n t}{P}\right) + b_n \sin\left(\frac{2\pi n t}{P}\right) \right)$$

With period $P = \frac{5}{1440}$ days (exact 5-minute simulated diurnal cycle) and Fourier order $N = 5$.
- $\varepsilon_t$ captures random Gaussian noise / jitter.

| Parameter | Configured Value | Design Rationale |
| :--- | :--- | :--- |
| `window_seconds` | `600` (10 minutes) | Captures two full 5-minute cycles so Prophet estimates phase and amplitude reliably. |
| `step` | `5s` | Matches Prometheus `scrape_interval: 5s`, yielding ~120 samples per 10-minute window. |
| `MIN_OBSERVATIONS` | `60` (5 minutes) | Ensures at least one full cycle before fitting Prophet; prevents premature noisy fits. |
| `FORECAST_HORIZON` | `120` seconds | Provides 2 minutes of lead time—sufficient for Kubernetes pod scheduling and readiness. |
| `daily/weekly/yearly_seasonality` | `False` | Disabled because sub-hour local experiments do not span multi-day calendars. |
| `simulated_diurnal` period | `5 / 1440` days | Compresses a 24-hour diurnal cycle into 5 minutes (`300s`). |
| `fourier_order` | `5` | Captures smooth sinusoidal curvature without overfitting 5-second jitter. |
| `seasonality_mode` | `"additive"` | Traffic amplitude oscillates symmetrically around a stable baseline load. |
| `FORECAST_CACHE_TTL` | `10.0` seconds | Avoids redundant Prophet refits when dashboard polls every `2s`. |

*Table 11: Prophet Forecasting Model Hyperparameters and Rationale.*

#### Capacity Translation Policy
Because the operator must provision enough pods to survive the **highest expected demand** during the upcoming `120s` horizon (not merely the average), `train_and_forecast()` selects the peak forecast row (`future_forecast["yhat"].idxmax()`). Assuming each `nginx:alpine` replica sustains $\text{CAPACITY\_PER\_POD} = 20$ requests per second:

$$\text{Recommended Replicas} = \max\left(1,\; \left\lceil \frac{\max_{t \in (t_0,\, t_0 + 120\text{s}]} \hat{y}(t)}{20} \right\rceil \right)$$

The Go operator then applies declarative cluster bounds:

$$\text{Desired Replicas} = \min\Big(\text{maxReplicas},\; \max\big(\text{minReplicas},\; \text{Recommended Replicas}\big)\Big)$$

### 4.5. Asynchronous Communication & Reconciliation Loop Design

Rather than blocking Kubernetes API watches or triggering synchronous scale hooks inside FastAPI, the system uses **asynchronous level-triggered reconciliation** in Go paired with **background thread sampling** in Python:

- **Go Reconciler (`controller.go`):** Uses `predicate.GenerationChangedPredicate{}` so `.status` updates do not trigger redundant immediate reconciliations. Instead, `Reconcile()` returns `ctrl.Result{RequeueAfter: pollInterval}` (every `15s` per `scaler.yaml`, or `10s`/`5s` on transient errors).
- **Python Background Sampler (`main.py`):** A daemon thread (`_background_sampler`) collects full cluster + Prometheus + Locust snapshots every `3.0s` into a thread-safe `deque(maxlen=240)` (12 minutes of rolling dashboard history).
- **Locust Sine-Wave Thread (`locust_manager.py`):** When `sine_wave` mode is enabled from the dashboard, a dedicated daemon thread recomputes the diurnal target every `3.0s` and posts updates to Locust's `/swarm` endpoint without blocking FastAPI workers.

```mermaid
sequenceDiagram
    autonumber
    participant Prom as Prometheus (:9090)
    participant API as FastAPI + Prophet (:8000)
    participant Op as Go Operator (Reconcile)
    participant K8s as Kubernetes API (Kind)
    participant UI as Web Dashboard

    loop Every 3s (Background Sampler)
        API->>Prom: GET /api/v1/query_range (600s, step=5s)
        Prom-->>API: Time-series RPS samples
        Note over API: Fit Prophet if cache > 10s & obs >= 60
        API->>K8s: kubectl get deployment, pods, pa
        K8s-->>API: Live Pod & CR state
    end

    loop Every 15s (pollIntervalSeconds)
        Op->>K8s: Get PredictiveAutoscaler & Deployment
        Op->>API: GET /api/v1/forecast/test-app
        API-->>Op: {predicted_demand, CI, recommended_replicas}
        Op->>Op: Clamp desiredReplicas in [minReplicas, maxReplicas]
        alt currentReplicas != desiredReplicas
            Op->>K8s: Update Deployment spec.replicas
            K8s-->>Op: Pods scheduled/terminated on worker nodes
        end
        Op->>K8s: Update PredictiveAutoscaler .status
    end

    loop Every 2s (UI Refresh)
        UI->>API: GET /api/v1/dashboard/state
        API-->>UI: KPIs, history, forecast curve, 240-pt timeline, fleet
    end
```
*Figure 3: Asynchronous Reconciliation & Telemetry Loop Sequence Diagram.*

### 4.6. Container & Kubernetes Deployment Architecture

In the final demonstration environment, Kubernetes workloads run inside a three-node **Kind** cluster (`kind-testcluster`) consisting of one control-plane node and two worker nodes (`testcluster-worker` and `testcluster-worker2`). The Go operator executes locally against the active kubeconfig context (with `--metrics-bind-address=:8083` to avoid port collisions) and can also be compiled into a minimal distroless container via `operator/Dockerfile`.

```mermaid
flowchart TB
    subgraph Host["Developer Workstation (Windows + Docker Desktop)"]
        FastAPI["FastAPI + Prophet (:8000)<br/>Dashboard UI + Forecast API"]
        LocustProc["Locust Load Engine (:8089)"]
        OperatorProc["Go Operator (manager.exe)<br/>Metrics :8083 | Health :8081"]
        PF1["kubectl port-forward<br/>svc/prometheus 9090:9090"]
        PF2["kubectl port-forward<br/>svc/test-app 8082:80"]
    end

    subgraph Kind["Kind Cluster: kind-testcluster"]
        CP["Node: testcluster-control-plane<br/>API Server | Scheduler | CRD Store"]
        subgraph W1["Node: testcluster-worker"]
            PodW1["test-app Pods<br/>(e.g., kxw8w, lvmfs, p6bm5)"]
            PromPod["Prometheus Pod (:9090)"]
        end
        subgraph W2["Node: testcluster-worker2"]
            PodW2["test-app Pods<br/>(e.g., 7xxtp, nd7gl, ql5vp)"]
            ExpPod["nginx-exporter Pod (:9113)"]
        end
    end

    LocustProc -->|:8082| PF2 --> PodW1 & PodW2
    FastAPI -->|:9090| PF1 --> PromPod
    OperatorProc -->|GET :8000| FastAPI
    OperatorProc -->|Kubeconfig API| CP
    FastAPI -->|kubectl| CP
```
*Figure 4: Kind Cluster (`kind-testcluster`) Multi-Node Deployment Topology.*

### 4.7. Security & Safety Guardrail Design Considerations

Even though the prototype operates in a local demonstration environment without multi-tenant user authentication, several defense-in-depth engineering guardrails were implemented:

1. **Non-Root Distroless Operator Container:** `operator/Dockerfile` uses a multi-stage build compiling a static Linux binary (`CGO_ENABLED=0`) into `gcr.io/distroless/static:nonroot` running as `USER 65532:65532`, eliminating shells and package managers from the runtime image.
2. **Declarative CRD Schema Validation:** `operator/config/crd.yaml` enforces `openAPIV3Schema` validation requiring `targetDeployment`, `predictionURL`, `minReplicas >= 1`, and `maxReplicas >= 1`.
3. **Strict Replica Clamping:** Both `main.py` (`_compute_replicas`) and `controller.go` independently clamp `desiredReplicas` between `minReplicas` and `maxReplicas`, ensuring an anomalous forecast cannot scale replicas to `0` (service outage) or unbounded values (cluster exhaustion).
4. **Input Validation via Pydantic:** All Locust control payloads (`LocustScaleRequest`, `LocustAdjustRequest`, `LocustModeRequest`) validate integer bounds (`user_count` in `[0, 1000]`, `spawn_rate` in `[1, 200]`, `cycle_length` in `[30, 3600]`) before dispatching subprocess or HTTP commands.
5. **Prometheus-First Non-Negative Sanitization:** All RPS forecasts and confidence bounds are floored via `max(0.0, ...)` so Prophet never emits physically meaningless negative request rates.

### 4.8. Scalability & Fault Tolerance

- **Graceful Degradation on ML / Prometheus Outages:** If Prometheus is disconnected or returns fewer than `60` observations, `get_dashboard_telemetry()` returns structured warm-up/offline metadata without crashing FastAPI. Similarly, if FastAPI is unreachable, `controller.go` logs the error, surfaces `Warning: ML service unreachable` in `.status.message`, leaves current pods untouched, and retries in `10s`.
- **Forecast Caching:** `_forecast_cache` (`10s` TTL protected by `_forecast_lock`) prevents high-frequency dashboard refreshes (`2s`) from saturating CPU with redundant Prophet model fits.
- **Leader Election & Health Probes:** `operator/main.go` exposes `/healthz` and `/readyz` on `:8081` and supports `--leader-elect` (`predictive-autoscaler-lock.minorproject.io`) so multiple operator replicas can run in active-standby HA mode in production.

### 4.9. System Advantages

1. **Proactive Capacity Readiness:** Pods are scheduled and warmed *before* peak RPS arrives, eliminating reactive scaling lag on periodic workloads.
2. **Kubernetes-Native UX:** Cluster administrators configure scaling declaratively via `kubectl apply -f scaler.yaml` and inspect state via `kubectl get pa`.
3. **Transparent ML Observability:** Rather than acting as a black box, the dashboard plots live RPS alongside Prophet's future trajectory, 95% confidence band, current pod capacity line, and per-node pod health.
4. **Interactive Mentor Demo Capability:** Built-in `Demo Scenario Presets` (`Calm`, `Moderate`, `Heavy`, `Sudden Spike`) and `Auto Sine-Wave` toggle allow instant reproducible load testing from the browser.

---

## 5. Software Development Methodology

### 5.1. Development Approach

The team adopted an **incremental, contract-first Agile approach**:
1. **Contract-First Interface:** Before full integration, both team members agreed on the `ForecastResponse` JSON schema (`target_workload`, `forecast_horizon_seconds`, `predicted_demand`, `confidence_lower`, `confidence_upper`, `recommended_replicas`), allowing `main.py` to serve dummy forecasts early (`c6955e0`) while the Go operator and Prophet pipeline matured independently.
2. **Empirical Validation Before Actuation:** Offline evaluation (`evaluate_prophet.py` and `evaluate_model.py`) validated Prophet's MAE/RMSE against a persistence baseline on real Prometheus CSV snapshots before connecting the model to live cluster scaling.

### 5.2. Agile Implementation

In Agile development, work is organized into iterative **sprints**—short, fixed-length cycles (2 weeks each in this project) that start with planning, proceed through coding and testing, and conclude with a reviewable working artifact.
- **Backlog & Prioritization:** Functional requirements (`FR-01`–`FR-13`) from the approved proposal were prioritized into core prototype deliverables (metric ingestion, Prophet forecast, CRD + Go controller, dashboard) vs. post-prototype extensions (Karpenter, HPA handoff).
- **Iterative Checkpoints:** Regular mentor reviews with **Shraddha Soni Ma'am** guided scope refinement—moving from early dummy endpoints (Sep 10) to full Prophet + Operator integration (Nov 1), to a live multi-node Kind interactive dashboard (Nov 29).

### 5.3. Tools & Practices

- **Version Control & Branching:** Git & GitHub collaboration (`tstanay445` and `Sahilkukreja30`) with feature branches merged via Pull Requests (`Merge pull request #1` on Nov 1, `Merge pull request #2` on Nov 29).
- **Reproducible Environments:** Python virtual environments pinned via `requirements.txt`; Go dependencies locked via `go.mod` / `go.sum`; developer workflows automated via `operator/Makefile` (`make install`, `make run`, `make demo`).
- **Declarative Infrastructure:** All cluster components (`prometheus.yaml`, `nginx-exporter.yaml`, `crd.yaml`, `demo_app.yaml`, `scaler.yaml`) stored as versioned YAML manifests.

### 5.4. Advantages of Methodology

- **Parallel Velocity:** Decoupling ML from Go operator development eliminated cross-team blocking.
- **Early Risk Discovery:** Collecting real Prometheus data early revealed warm-up delays (`MIN_OBSERVATIONS = 60`), local port collisions (`8080`/`8082`/`8083`), and spike sensitivity well before final submission.
- **Continuous Demo Readiness:** Every sprint ended with a runnable slice—from raw RPS collection scripts to offline plots to live Kind scaling.

---

## 6. System Implementation

### 6.1. Development Environment & Kind Cluster Setup

| Component | Configuration / Command |
| :--- | :--- |
| **Operating System** | Windows 10/11 with PowerShell & Docker Desktop |
| **Kubernetes Cluster** | Kind (`kind-testcluster`) with 1 control-plane & 2 worker nodes (`testcluster-worker`, `testcluster-worker2`) |
| **Python Runtime** | Python `3.11.8` (`venv`) with `fastapi`, `uvicorn[standard]`, `prophet`, `pandas`, `scikit-learn`, `matplotlib`, `locust` |
| **Go Toolchain** | Go `1.27.2` with `sigs.k8s.io/controller-runtime v0.19.0`, `k8s.io/api v0.31.0` |
| **Local Port Mapping** | `:8000` FastAPI & Dashboard · `:8082` Nginx `test-app` · `:8083` Operator Metrics · `:8089` Locust UI · `:9090` Prometheus UI |

*Table 12: Development Environment & Cluster Prerequisites.*

### 6.2. Metrics Collection & Prometheus Pipeline Implementation

The observability pipeline begins inside [operator/config/demo_app.yaml](file:///D:/SEM%20VII%20project/predictive_kubernets_forecasting/operator/config/demo_app.yaml), which configures Nginx via a ConfigMap (`nginx-metrics-conf`) to listen on two ports:
- **Port `80`:** Serves the standard Nginx root page for simulated user requests.
- **Port `8080`:** Exposes `/stub_status` (`stub_status; allow all;`), selected internally by the `nginx-status` Service ([nginx-status-service.yaml](file:///D:/SEM%20VII%20project/predictive_kubernets_forecasting/nginx-status-service.yaml)).

The [nginx-exporter.yaml](file:///D:/SEM%20VII%20project/predictive_kubernets_forecasting/nginx-exporter.yaml) Deployment runs `nginx/nginx-prometheus-exporter:1.4.2` with `--nginx.scrape-uri=http://nginx-status:8080/stub_status` and exposes metrics on port `9113`. Finally, [prometheus.yaml](file:///D:/SEM%20VII%20project/predictive_kubernets_forecasting/prometheus.yaml) deploys `prom/prometheus:v3.5.0` configured with `scrape_interval: 5s` targeting `nginx-exporter:9113`.

To capture offline datasets for training and evaluation, three dedicated scripts were implemented:
- [collect_prometheus_history.py](file:///D:/SEM%20VII%20project/predictive_kubernets_forecasting/collect_prometheus_history.py): Queries `rate(nginx_http_requests_total[30s])` for 15 minutes (`180` samples) into `prometheus_rps_history.csv`.
- [collect_training_data.py](file:///D:/SEM%20VII%20project/predictive_kubernets_forecasting/collect_training_data.py): Queries `rate(nginx_http_requests_total[1m])` for 60 minutes (`3600s`) at `5s` intervals into `prometheus_rps_training.csv`.
- [collect_spike_data.py](file:///D:/SEM%20VII%20project/predictive_kubernets_forecasting/collect_spike_data.py): Queries `rate(nginx_http_requests_total[1m])` for 10 minutes (`600s`) during burst traffic into `prometheus_rps_spikes.csv`.

### 6.3. Prophet ML Forecasting & Evaluation Implementation

The live forecasting logic resides in [data_pipeline.py](file:///D:/SEM%20VII%20project/predictive_kubernets_forecasting/data_pipeline.py):

1. **`_query_prometheus_range(window_seconds=600, step="5s", timeout=30.0)`:** Queries `PROMETHEUS_URL/api/v1/query_range` for `rate(nginx_http_requests_total[1m])`, converts Unix timestamps into Pandas `datetime` (`ds`) and numeric RPS (`y`), drops NaNs, and sorts chronologically.
2. **`_fit_and_predict(df_prophet, horizon_seconds=120)`:** Instantiates `Prophet` with default daily/weekly/yearly seasonalities disabled, adds `simulated_diurnal` seasonality (`period=5/1440`, `fourier_order=5`, `seasonality_mode="additive"`), fits `df_prophet`, creates a 1-second frequency future dataframe for `120` periods, and returns the forecast tail.
3. **`train_and_forecast()`:** Validates `len(df) >= 60` (`MIN_OBSERVATIONS`), invokes `_fit_and_predict`, logs `30s`/`60s`/`120s` horizons, and returns the peak `yhat`, `yhat_lower`, and `yhat_upper` values clamped at `>= 0.0`.
4. **`get_dashboard_telemetry()`:** Thread-safe, non-raising wrapper with a `10s` cache (`_forecast_lock`, `_forecast_cache`) that returns Prometheus connectivity status, warm-up progress (`Warming up Prophet (X/60 samples)`), the trailing `120` history points, and every 5th future forecast point (5-second spacing) for smooth dashboard rendering.

Offline benchmarking is implemented in two scripts:
- [evaluate_prophet.py](file:///D:/SEM%20VII%20project/predictive_kubernets_forecasting/evaluate_prophet.py): Performs a chronological split on `prometheus_rps_history.csv` (first `120` samples for training, remaining samples for testing the 3rd cycle) and computes MAE/RMSE.
- [evaluate_model.py](file:///D:/SEM%20VII%20project/predictive_kubernets_forecasting/evaluate_model.py): Implements a rigorous **rolling-origin evaluation** over `prometheus_rps_training.csv` using a 10-minute sliding training window (`TRAINING_WINDOW`), stepping every `EVALUATION_INTERVAL = 30` seconds across horizons `[30, 60, 120]`, matching actuals within `MATCH_TOLERANCE = 3s`, and saving comparative predictions (`prophet_prediction` vs. `persistence_prediction`) to `model_comparison_results.csv`.

### 6.4. FastAPI Service, Locust Manager & Live Control Dashboard Implementation

The application server in [main.py](file:///D:/SEM%20VII%20project/predictive_kubernets_forecasting/main.py) integrates ML inference, load orchestration, cluster inspection, and frontend delivery:

- **Lifespan Management:** On startup, FastAPI spawns `_background_sampler` (`daemon=True`), sampling `_collect_state(DEFAULT_WORKLOAD)` every `3.0s` into `_timeline` (`deque(maxlen=240)`). On shutdown, it signals `_sampler_stop` and calls `locust_manager.cleanup()`.
- **Kubernetes Inspector ([k8s_status.py](file:///D:/SEM%20VII%20project/predictive_kubernets_forecasting/k8s_status.py)):** Executes `kubectl` subprocesses (`2.5s` timeout) to fetch `config current-context`, `deployment/test-app`, labeled pods (`-l app=test-app`, extracting phase, readiness, restarts, IP, and worker node name), and `predictiveautoscalers.autoscaling.minorproject.io` CR specs/status.
- **Locust Orchestrator ([locust_manager.py](file:///D:/SEM%20VII%20project/predictive_kubernets_forecasting/locust_manager.py)):** Either attaches to an already-running Locust instance on `:8089` or spawns `locust_script.py` with `LOCUST_AUTO_SHAPE=0`. It supports instant relative scaling (`adjust_users`), exact target scaling (`set_users`), and a background `_run_sine_loop` thread implementing:

$$\text{users}(t) = \text{base\_load} + \text{peak\_amplitude} \cdot \frac{\sin\left(\frac{2\pi (t \bmod T)}{T} - \frac{\pi}{2}\right) + 1}{2} + \text{jitter}(\pm 4\%)$$

- **Interactive Dashboard ([static/dashboard.html](file:///D:/SEM%20VII%20project/predictive_kubernets_forecasting/static/dashboard.html)):** A dark-themed single-page console featuring a 5-stage pipeline health strip (`Locust -> Prometheus -> Prophet ML -> Go Operator -> K8s Pods`), 5 KPI cards, two custom HTML5 Canvas charts (`Current Demand & Prophet Forecast` with confidence band and pod capacity line; `Current Pods vs Demand Pods`), an Interactive Load Controller (with instant delta buttons, slider, scenario presets, and sine-wave toggle), a Pod Fleet panel, and a `PredictiveAutoscaler` Operator inspector. It also includes an explicit client-side `Demo Simulation` toggle for offline previewing when no cluster is attached.

### 6.5. Go Kubernetes Operator, CRD & Error Handling Implementation

The Kubernetes control plane in `operator/` implements a standard `controller-runtime` operator:

- **API Registration & Types ([operator/api/v1alpha1/types.go](file:///D:/SEM%20VII%20project/predictive_kubernets_forecasting/operator/api/v1alpha1/types.go)):** Defines `PredictiveAutoscaler`, `PredictiveAutoscalerList`, `PredictiveAutoscalerSpec`, `PredictiveAutoscalerStatus`, and deep-copy methods (`DeepCopyInto`, `DeepCopy`, `DeepCopyObject`) registered with `autoscaling.minorproject.io/v1alpha1`.
- **Manager Entrypoint ([operator/main.go](file:///D:/SEM%20VII%20project/predictive_kubernets_forecasting/operator/main.go)):** Registers `clientgoscheme`, `appsv1`, and `autoscalingv1alpha1` schemes, parses CLI flags (`--metrics-bind-address`, `--health-probe-bind-address`, `--leader-elect`), configures Zap development logging, attaches a `5s` timeout `http.Client` to `PredictiveAutoscalerReconciler`, and registers `/healthz` and `/readyz` checks.
- **Reconciliation State Machine ([operator/controllers/controller.go](file:///D:/SEM%20VII%20project/predictive_kubernets_forecasting/operator/controllers/controller.go)):**
  1. Fetches the `PredictiveAutoscaler` CR (`client.IgnoreNotFound(err)`).
  2. Resolves `pollInterval` (default `30s`, configured `15s` in `scaler.yaml`).
  3. Fetches the target `appsv1.Deployment`; if missing, sets `Error: target deployment '...' not found` and requeues after `pollInterval`.
  4. Calls `fetchForecast(pa.Spec.PredictionURL)`; on HTTP or JSON decode failure, logs error, sets `Warning: ML service unreachable: ...`, and requeues after `10s`.
  5. Clamps `forecast.RecommendedReplicas` between `pa.Spec.MinReplicas` and `pa.Spec.MaxReplicas`.
  6. Compares `currentReplicas` vs. `desiredReplicas`; if different, mutates `deployment.Spec.Replicas`, updates via `r.Update`, and records `pa.Status.LastScaleTime`. If `r.Update` fails (e.g., optimistic concurrency conflict), logs error and retries in `5s`.
  7. Updates `.status` (`CurrentReplicas`, `DesiredReplicas`, `LastPredictedDemand`, `Message`) via `r.Status().Update`.

```mermaid
stateDiagram-v2
    [*] --> FetchCR: Reconcile Triggered
    FetchCR --> DeploymentCheck: CR Found
    FetchCR --> [*]: CR Deleted (IgnoreNotFound)

    DeploymentCheck --> QueryML: Target Deployment Found
    DeploymentCheck --> RequeuePoll: Not Found (Update Status Error)

    QueryML --> ClampReplicas: HTTP 200 JSON Decoded
    QueryML --> Requeue10s: Timeout / HTTP Error (Warning Status)

    ClampReplicas --> CompareReplicas: Bound in [minReplicas, maxReplicas]
    CompareReplicas --> ScaleDeployment: current != desired
    CompareReplicas --> UpdateHealthyStatus: current == desired

    ScaleDeployment --> UpdateHealthyStatus: Update Succeeded (Set LastScaleTime)
    ScaleDeployment --> Requeue5s: Update Conflict / Error

    UpdateHealthyStatus --> RequeuePoll: Status Updated (Healthy)
    RequeuePoll --> FetchCR: After pollIntervalSeconds
    Requeue10s --> FetchCR: After 10s
    Requeue5s --> FetchCR: After 5s
```
*Figure 5: `PredictiveAutoscaler` Operator State Machine.*

---

## 7. System Testing

### 7.1. Testing Objectives

1. **Forecast Accuracy Validation:** Verify that Prophet outperforms a naïve persistence baseline across short (`30s`), medium (`60s`), and scaling-relevant (`120s`) forecast horizons on periodic traffic.
2. **Closed-Loop Cluster Actuation:** Confirm that the Go operator accurately parses FastAPI JSON responses, scales `test-app` replicas up and down in Kind, and distributes pods across worker nodes.
3. **Boundary & Guardrail Enforcement:** Ensure `minReplicas` and `maxReplicas` constraints are never violated and that transient outages (Prometheus down, ML service unreachable, missing Deployment) do not crash the operator or dashboard.
4. **Burst Behavior Characterization:** Analyze system behavior under sudden, unscheduled load spikes (`locust_spike.py`) to quantify operational boundaries.

### 7.2. Test Cases

| Test ID | Module | Scenario / Input | Expected Output | Observed Result |
| :--- | :--- | :--- | :--- | :--- |
| **TC-01** | Prometheus Pipeline | `prometheus_test.py` against `:9090` | HTTP 200, `status: success`, live `nginx_http_requests_total` rate | **Pass** — Continuous 5s samples collected across 15m, 60m, and 10m runs |
| **TC-02** | ML Offline Eval (15m) | `evaluate_prophet.py` on `prometheus_rps_history.csv` (120 train / 60 test) | Prophet predicts 3rd cycle accurately | **Pass** — 3rd diurnal wave tracked cleanly |
| **TC-03** | ML Rolling Eval (60m) | `evaluate_model.py` on `prometheus_rps_training.csv` (`96` origins) | Prophet beats Persistence MAE & RMSE at `30s`, `60s`, `120s` | **Pass** — MAE reduced by `89.75%` (30s), `94.48%` (60s), `96.17%` (120s) |
| **TC-04** | FastAPI Endpoint | `GET /api/v1/forecast/test-app` | Valid `ForecastResponse` JSON with non-negative demand & `recommended_replicas >= 1` | **Pass** — Returns demand, 95% CI, horizon `120`, and integer replicas |
| **TC-05** | Proactive Scale-Up | Increase Locust users (`103` users, `~102.5` RPS) | Operator scales `test-app` to `6` replicas (`ceil(102.6/20) = 6`) | **Pass** — `6/6` pods running & ready across `worker` and `worker2` |
| **TC-06** | Proactive Scale-Down | Reduce Locust load so predicted demand falls below `20` RPS | Operator scales `test-app` down back toward `minReplicas` (`1`) | **Pass** — Verified `2 -> 1` and multi-pod scale-down reconciliation |
| **TC-07** | Dashboard & Locust UI | Trigger `Apply Load`, `+/-` deltas, and `Auto Sine-Wave` in `:8000` | Locust swarm updates dynamically and charts reflect live RPS/pods | **Pass** — `LocustManager` updates `:8089` and UI renders `IN SYNC` |
| **TC-08** | Sudden Spike Stress | Run `locust_spike.py` (`20 -> 100 -> 20 -> 140 -> 20 -> 80 -> 20` users) | Capture burst dynamics (`0.22` to `91.58` RPS) to test non-periodic behavior | **Observed** — Highlighted periodicity limitation on unscheduled bursts |

*Table 13: System Test Cases Matrix.*

### 7.3. Testing Tools

- **Locust (`locust_script.py` & `locust_spike.py`):** Synthetic HTTP traffic generator supporting interactive Web UI (`:8089`), REST `/swarm` automation via `LocustManager`, 5-minute sinusoidal diurnal waves, and 10-minute sudden multi-spike stress profiles.
- **Prometheus (`:9090`):** TSDB and PromQL verification console for inspecting raw `rate(nginx_http_requests_total[1m])` curves.
- **Python Evaluation Suite (`evaluate_model.py`, `evaluate_prophet.py`, `scikit-learn`, `numpy`):** Automated calculation of MAE, RMSE, and max error over rolling origins.
- **`kubectl` & Go Operator Zap Logs:** Real-time verification of Deployment replica counts, Pod scheduling across Kind nodes (`kubectl get pods -o wide`), and `PredictiveAutoscaler` status (`kubectl get pa`).

### 7.4. Fault-Tolerance, Guardrail & Edge-Case Testing

| Scenario | Trigger Condition | System Behavior Verified |
| :--- | :--- | :--- |
| **Prophet Warm-up State** | `< 60` Prometheus samples (`MIN_OBSERVATIONS = 60`) | `data_pipeline.py` sets `model_ready = False`, status `"Warming up Prophet (X/60 samples)"`, and falls back to `current_rps` without throwing exceptions. |
| **Max Replica Guardrail** | Predicted RPS `> 200` (`raw > 10` pods) | Both `_compute_replicas()` and `controller.go` clamp `desiredReplicas` to `maxReplicas` (`10`), preventing cluster resource exhaustion. |
| **Min Replica Guardrail** | Traffic stopped (`0.22` RPS -> `ceil = 1` or `0`) | Replicas never drop below `minReplicas` (`1`), preserving baseline availability. |
| **ML Service Unreachable** | FastAPI stopped or port `:8000` unreachable | `controller.go` times out after `5s`, sets `.status.message = "Warning: ML service unreachable: ..."`, keeps existing pods running, and retries in `10s`. |
| **Dashboard Fetch Transient** | FastAPI briefly busy/restarting during `2s` UI poll | `dashboard.html` displays non-crashing top error banner (`Backend unreachable: Failed to fetch`, visible in Figure 6) and automatically recovers on the next `2s` poll cycle. |

*Table 14: Fault-Tolerance & Guardrail Test Scenarios.*

---

## 8. Output Forms & Reports

### 8.1. Forecast API Response & OpenAPI Output

FastAPI automatically generates interactive Swagger/OpenAPI documentation at `http://localhost:8000/docs`. Calling `GET http://127.0.0.1:8000/api/v1/forecast/test-app` produces a structured JSON response matching the `ForecastResponse` Pydantic schema:

```json
{
  "target_workload": "test-app",
  "forecast_horizon_seconds": 120,
  "predicted_demand": 29.91,
  "confidence_lower": 29.53,
  "confidence_upper": 30.26,
  "recommended_replicas": 2
}
```
*Output 1: Sample `GET /api/v1/forecast/test-app` JSON response during a sine-wave peak (`~30` RPS).*

### 8.2. Live Control & Telemetry Dashboard Output

Figures 6 and 7 show screenshots captured from the live demonstration on Kind cluster **`kind-testcluster`** (`http://localhost:8000/`).

![Live Control Dashboard Top View](docs/figures/dashboard_live_top.jpg)
*Figure 6: Live Control & Telemetry Dashboard (`kind-testcluster`) — Pipeline Health Strip (`Locust -> Prometheus -> Prophet ML -> Go Operator -> K8s Pods`, `Prophet active (121 samples)`), Top 5 KPIs (`102.5 req/s` current demand, `102.6 req/s` predicted `+120s` peak with `95% CI: 102.5 – 102.8`, `6/6` pods ready, `103` Locust virtual users), Current Demand & Prophet Forecast chart against the `120 RPS` capacity ceiling, and Interactive Load Controller.*

![Live Control Dashboard Bottom View](docs/figures/dashboard_live_bottom.jpg)
*Figure 7: Live Control & Telemetry Dashboard (`kind-testcluster`) — Current Pods vs. Demand Pods synchronized at `6` replicas, Demo Scenario Presets, Kubernetes Pod Fleet showing all `6` `test-app` pods `Running · Ready` (`0` restarts) balanced across `testcluster-worker` (`kxw8w`, `lvmfs`, `p6bm5`) and `testcluster-worker2` (`7xxtp`, `nd7gl`, `ql5vp`), and `PredictiveAutoscaler` Operator panel (`test-app-scaler`, `1–10 pods`, `15s` poll interval, `Demand: 102.7 req/s -> Replicas: 6 (Healthy)`).*

### 8.3. Kubernetes Operator Logs & Custom Resource Status

During live operation, the Go operator emits structured Zap logs and maintains live status on the `PredictiveAutoscaler` resource (`kubectl get pa -w`):

```text
INFO    Starting Predictive Autoscaler Operator Manager
INFO    Reconciling PredictiveAutoscaler    {"name": "test-app-scaler", "target": "test-app"}
INFO    Received ML Forecast                {"predictedDemand": 21.64, "recommendedReplicas": 2}
INFO    Proactively scaling deployment      {"deployment": "test-app", "currentReplicas": 1, "desiredReplicas": 2, "predictedDemand": 21.64}
```
*Output 2: Representative Go Operator (`controller.go`) reconciliation and scaling log output.*

Querying the custom resource via `kubectl get pa` displays the custom `additionalPrinterColumns` defined in `crd.yaml`:

```text
NAME              TARGET     DESIRED   CURRENT   DEMAND   AGE
test-app-scaler   test-app   6         6         102.7    25m
```
*Output 3: Expected `kubectl get pa` tabular summary aligned with the Figure 7 live operator state.*

### 8.4. Error Handling & Warm-up State Outputs

When components start up or encounter temporary disconnection, predictable error messages are surfaced without process crashes:

- **Operator — ML Service Unreachable:**
  `pa.Status.Message = "Warning: ML service unreachable: GET http://127.0.0.1:8000/api/v1/forecast/test-app failed: ..."` (requeues in `10s`).
- **Operator — Missing Target Deployment:**
  `pa.Status.Message = "Error: target deployment 'test-app' not found"` (requeues in `pollInterval`).
- **Dashboard Telemetry — Prophet Warm-up (`< 60` samples):**
  `model_status = "Warming up Prophet (34/60 samples)"`, `model_ready = false`.
- **Dashboard Frontend — Backend Restart / Fetch Failure:**
  Red error banner displayed at top of UI (`Backend unreachable: Failed to fetch`, visible in Figure 6) while preserving previously rendered chart state until connectivity resumes.

### 8.5. Model Evaluation Reports

Four empirical Prometheus datasets were recorded on **November 1, 2026** and analyzed to validate the forecasting pipeline:

| Dataset File | Duration | Samples | Min RPS | Max RPS | Mean RPS | Std Dev | Purpose |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `prometheus_rps_history.csv` | 14.99 min | 180 | 5.3170 | 31.4844 | 18.2228 | 9.0302 | Initial 3-cycle train/test evaluation (`evaluate_prophet.py`) |
| `prometheus_rps_training.csv` | 59.95 min | 717 | 5.8855 | 31.5551 | 18.2762 | 8.6530 | 12-cycle training & rolling-origin benchmark (`evaluate_model.py`) |
| `model_comparison_results.csv` | 47.50 min | 288 rows | — | — | — | — | `96` rolling origins × `3` horizons (`30s`, `60s`, `120s`) |
| `prometheus_rps_spikes.csv` | 9.96 min | 120 | 0.2183 | 91.5810 | 19.9870 | 24.1209 | Unscheduled sudden burst stress workload (`locust_spike.py`) |

*Table 15: Summary of Collected Prometheus Evaluation Datasets.*

#### Initial 15-Minute Chronological Evaluation
Figure 8 illustrates the 15-minute `prometheus_rps_history.csv` dataset (`09:45:37` – `10:00:37`), showing the chronological boundary used by `evaluate_prophet.py` where the first `120` samples (two 5-minute cycles) train Prophet to forecast the third cycle.

![15-Minute Prometheus History Split](docs/figures/fig_history_split.png)
*Figure 8: 15-Minute Prometheus History & Chronological Train/Test Split (`evaluate_prophet.py`).*

#### 60-Minute Sine-Wave Training Dataset
Figure 9 visualizes the full 1-hour `prometheus_rps_training.csv` capture (`17:10:05` – `18:10:03`, `717` observations) spanning 12 continuous 5-minute diurnal cycles oscillating cleanly between `~5.9` and `~31.6` RPS, crossing the `20 RPS` 1-pod capacity line on every cycle.

![60-Minute Prometheus Training Sine Wave](docs/figures/fig_training_sine_wave.png)
*Figure 9: 60-Minute Prometheus Sine-Wave Training Dataset (`prometheus_rps_training.csv`) with 1-Replica and 2-Replica Capacity Thresholds.*

#### Rolling-Origin Forecast Evaluation: Prophet vs. Persistence Baseline
Using `evaluate_model.py`, a 10-minute sliding training window was evaluated every `30s` across `n = 96` origins (`17:20:05` to `18:07:35`) for `30s`, `60s`, and `120s` horizons. Table 16 and Figures 10–11 present the exact computed results from `model_comparison_results.csv`.

| Horizon | Origins (`n`) | Prophet MAE (RPS) | Prophet RMSE (RPS) | Prophet Max Err | Persistence MAE (RPS) | Persistence RMSE (RPS) | Persistence Max Err | MAE Reduction | RMSE Reduction |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **30s** | 96 | **0.5397** | **0.7109** | 2.3480 | 5.2676 | 5.9225 | 10.9065 | **89.75%** | **88.00%** |
| **60s** | 96 | **0.5356** | **0.6949** | 2.1304 | 9.7106 | 10.7189 | 16.4296 | **94.48%** | **93.52%** |
| **120s** | 96 | **0.5858** | **0.7168** | 2.2616 | 15.3147 | 16.7481 | 23.8514 | **96.17%** | **95.72%** |

*Table 16: Rolling-Origin Evaluation Results — Prophet vs. Persistence Baseline (`n = 96` Origins per Horizon).*

![Prophet vs Persistence Horizon Curves](docs/figures/fig_prophet_vs_persistence.png)
*Figure 10: Rolling-Origin Forecast Comparison — Actual Future RPS vs. Prophet Forecast vs. Persistence Baseline at 30s, 60s, and 120s Horizons.*

![MAE and RMSE Comparison Bar Chart](docs/figures/fig_mae_rmse_comparison.png)
*Figure 11: Forecast Error Comparison — MAE and RMSE Across 30s, 60s, and 120s Horizons.*

**Key Analytical Insight:** As the forecast horizon grows from `30s` to `120s`, the persistence baseline (`yhat(t+h) = y(t)`) suffers severe phase lag—its MAE nearly triples from `5.27` to `15.31` RPS (`16.75` RMSE) because a 120-second shift approaches half of the 300-second wave period (predicting troughs during peaks and vice versa). In contrast, Prophet's MAE remains flat below `0.59` RPS across all three horizons, demonstrating accurate phase and amplitude tracking 2 minutes ahead of demand.

#### Sudden Spike Stress Workload Analysis
Figure 12 plots the 10-minute `prometheus_rps_spikes.csv` capture (`19:28:15` – `19:38:13`, `120` samples) generated via `locust_spike.py`. Unlike the periodic sine wave, this workload exhibits two abrupt, non-stationary bursts—peaking at **`91.58` RPS** (`19:29:36`, requiring `5` pods) and **`52.91` RPS** (`19:32:36`, requiring `3` pods)—before collapsing to **`0.22` RPS** (`19:34:32` onward). Because `evaluate_model.py` was not run offline against `prometheus_rps_spikes.csv` in the submitted CSVs, quantitative MAE/RMSE metrics are not reported for the spike trace; qualitatively, this stress dataset demonstrates why pure periodicity-based models cannot anticipate unscheduled flash crowds without reactive HPA fallback or external event signals.

![Sudden Spike Stress Workload](docs/figures/fig_spike_workload.png)
*Figure 12: 10-Minute Sudden Spike Stress Workload (`prometheus_rps_spikes.csv`) and Required Pod Capacity (`ceil(RPS / 20)`).*

---

## 9. Limitations

| Area | Current Prototype Limitation | Impact / Context |
| :--- | :--- | :--- |
| **Synthetic Periodic Workload** | Prophet uses a hardcoded `5/1440` day (`300s`) Fourier period tuned for Locust's sine-wave shape. | Accurately models controlled periodic tests, but does not generalize directly to production multi-day traffic or unscheduled flash spikes (`prometheus_rps_spikes.csv`). |
| **Single Metric Input** | Scaling relies solely on HTTP RPS (`rate(nginx_http_requests_total[1m])`). | CPU-bound, memory-bound, or slow-query workloads where latency rises without RPS increases are not modeled. |
| **Static Capacity Constant** | Assumes `CAPACITY_PER_POD = 20` RPS uniformly across workloads. | Real microservices have varying throughput limits requiring empirical load calibration or multi-regressor models. |
| **Scale-Down Stabilization** | Operator updates `spec.replicas` immediately whenever `desiredReplicas != currentReplicas`. | Rapid oscillations near a `20` RPS boundary can trigger frequent pod churn without a scale-down cooldown window. |
| **Proposal Features Deferred** | HPA coordination (`FR-08`), Karpenter node pre-warming (`FR-09`), Helm charts, and AWS EKS deployment were outside the local Kind prototype. | Direct Deployment scaling works cleanly standalone, but coexisting alongside a live Kubernetes HPA requires explicit ownership handoff before production use. |
| **Host-Local ML & Operator Execution** | FastAPI (`:8000`) and Go Operator (`manager.exe`) run on the local host via `kubectl port-forward`, rather than as in-cluster Deployments. | Simplifies live debugging and interactive Locust UI control, though production deployment should containerize both inside the cluster. |

*Table 17: Prototype Limitations vs. Initial Project Proposal Scope.*

---

## 10. Conclusion & Future Scope

### 10.1. Conclusion

The **Predictive Autoscaling Layer for Kubernetes** successfully demonstrates that combining time-series machine learning with a custom Kubernetes Operator closes the provisioning lag inherent in traditional reactive autoscaling. Across a 11.5-week Agile development cycle at **IIPS, DAVV**, the team delivered a complete, end-to-end closed-loop system uniting Prometheus observability, Facebook Prophet forecasting over FastAPI, interactive Locust traffic orchestration, a live web telemetry console, and a Go `controller-runtime` operator managing a declarative `PredictiveAutoscaler` CRD.

Quantitative rolling-origin evaluation over 1 hour of Prometheus telemetry confirmed that Prophet reduces forecasting MAE by **89.75% (30s)**, **94.48% (60s)**, and **96.17% (120s)** compared to a persistence baseline on periodic traffic. Furthermore, live validation on a multi-node **Kind** cluster (`kind-testcluster`) verified proactive scaling up to `6` replicas across `testcluster-worker` and `testcluster-worker2` under `102.5+` RPS load, accompanied by real-time dashboard visualization and robust safety guardrails.

### 10.2. Future Scope

1. **Hybrid Predictive + Reactive HPA Coordination (`FR-08`):** Implement an ownership/coordination state machine where the Go operator raises `HPA.spec.minReplicas` ahead of predicted peaks while allowing native HPA to absorb unscheduled sudden spikes.
2. **Karpenter Node Pre-Warming (`FR-09`):** Integrate with Karpenter on AWS EKS so predicted pod counts exceeding available cluster CPU/memory trigger proactive EC2 node provisioning.
3. **Confidence-Aware & Stabilized Scaling:** Incorporate `confidence_upper` / `confidence_lower` spread thresholds (`FR-05`) and configurable scale-down cooldown windows to prevent replica flapping.
4. **Multi-Model & Multi-Metric Benchmarking:** Evaluate LSTM, Temporal Fusion Transformers, or Gradient Boosted Trees alongside Prophet using combined Prometheus features (RPS, p95 latency, CPU, and memory) and external event regressors.
5. **In-Cluster Packaging via Helm:** Package Prometheus, the Python ML FastAPI Deployment, RBAC manifests, CRD, and containerized Go operator (`operator/Dockerfile`) into a single `helm install` chart.

---

## 11. Bibliography

1. **Kubernetes Documentation — Horizontal Pod Autoscaling:** *Horizontal Pod Autoscaler Walkthrough & Algorithm Details*, Cloud Native Computing Foundation (CNCF). https://kubernetes.io/docs/tasks/run-application/horizontal-pod-autoscale/
2. **Kubernetes Operator Pattern & `controller-runtime`:** *Kubebuilder Book & sigs.k8s.io/controller-runtime Documentation*, CNCF. https://book.kubebuilder.io/
3. **Taylor, S. J., & Letham, B. (2018):** *Forecasting at Scale*, The American Statistician, 72(1), 37–45 (Facebook Prophet). https://facebook.github.io/prophet/
4. **Prometheus Documentation:** *PromQL Querying & HTTP API (`/api/v1/query_range`)*, CNCF. https://prometheus.io/docs/prometheus/latest/querying/api/
5. **Kind (Kubernetes in Docker):** *Multi-Node Local Kubernetes Clusters*, Kubernetes SIGs. https://kind.sigs.k8s.io/
6. **FastAPI & Pydantic Documentation:** *Modern Python Web APIs and Schema Validation*. https://fastapi.tiangolo.com/
7. **Locust Documentation:** *An Open Source Load Testing Tool & Custom `LoadTestShape` Classes*. https://docs.locust.io/
8. **Karpenter Documentation:** *Just-in-Time Nodes for Kubernetes*. https://karpenter.sh/

---

## 12. Appendices

### Appendix A: Repository Directory Structure

```text
predictive_kubernets_forecasting/
├── main.py                                      # FastAPI forecast API, dashboard state, background sampler
├── data_pipeline.py                             # Prometheus PromQL client, Prophet fit/predict & 10s cache
├── k8s_status.py                                # kubectl inspector for Deployment, Pods & PredictiveAutoscaler CR
├── locust_manager.py                            # Programmatic Locust controller & sine-wave background thread
├── locust_script.py                             # Locust HttpUser + optional 5m RealisticDiurnalTraffic shape
├── locust_spike.py                              # SuddenSpikeShape (10m burst workload)
├── locustfile.py                                # Basic Locust HttpUser definition
├── evaluate_model.py                            # Rolling-origin Prophet vs Persistence benchmark (30s/60s/120s)
├── evaluate_prophet.py                          # 15-minute chronological split evaluation + Matplotlib plot
├── collect_metrics.py                           # Continuous Prometheus RPS CSV logger
├── collect_prometheus_history.py                # 15-minute RPS snapshot collector
├── collect_training_data.py                     # 60-minute RPS training dataset collector
├── collect_spike_data.py                        # 10-minute sudden spike dataset collector
├── prometheus_test.py                           # Quick Prometheus query connectivity check
├── plot_prometheus_history.py                   # Plot 3-cycle history CSV
├── visualize_metrics.py                         # Generic RPS CSV plotter
├── prometheus.yaml                              # Prometheus v3.5.0 ConfigMap, Deployment & NodePort Service
├── nginx-exporter.yaml                          # nginx-prometheus-exporter:1.4.2 Deployment
├── nginx-exporter-service.yaml                  # nginx-exporter ClusterIP Service (:9113)
├── nginx-status-service.yaml                    # nginx-status ClusterIP Service (:8080)
├── nginx-metrics.conf                           # Standalone Nginx config exposing /stub_status
├── requirements.txt                             # Python dependencies
├── readme.md                                    # Quickstart & setup guide
├── PROJECT_DOCUMENTATION.md                     # Complete project report (this document)
├── docs/figures/                                # Generated evaluation charts & live Kind dashboard screenshots
├── static/
│   └── dashboard.html                           # Live Control & Telemetry Dashboard UI
└── operator/
    ├── main.go                                  # Go Operator manager entrypoint (:8080/:8083 metrics, :8081 probes)
    ├── go.mod / go.sum                          # Go 1.27.2 & controller-runtime v0.19.0 dependencies
    ├── Dockerfile                               # Multi-stage distroless non-root operator build
    ├── Makefile                                 # Targets: install, build, run, demo, clean
    ├── api/v1alpha1/
    │   └── types.go                             # PredictiveAutoscaler CRD Go types & DeepCopy methods
    ├── controllers/
    │   └── controller.go                        # Reconciler loop, FastAPI client, guardrail clamping
    └── config/
        ├── crd.yaml                             # CustomResourceDefinition manifest
        ├── demo_app.yaml                        # nginx:alpine test-app Deployment, ConfigMap & Service
        └── scaler.yaml                          # Sample PredictiveAutoscaler CR (test-app-scaler)
```

### Appendix B: Key Kubernetes Manifests

#### B.1. `PredictiveAutoscaler` Custom Resource Instance (`operator/config/scaler.yaml`)

```yaml
apiVersion: autoscaling.minorproject.io/v1alpha1
kind: PredictiveAutoscaler
metadata:
  name: test-app-scaler
  namespace: default
spec:
  targetDeployment: test-app
  predictionURL: "http://127.0.0.1:8000/api/v1/forecast/test-app"
  minReplicas: 1
  maxReplicas: 10
  pollIntervalSeconds: 15
```

#### B.2. Prometheus Deployment & Scrape Config (`prometheus.yaml`)

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: prometheus-config
  namespace: default
data:
  prometheus.yml: |
    global:
      scrape_interval: 5s

    scrape_configs:
      - job_name: 'nginx-exporter'
        static_configs:
          - targets: ['nginx-exporter:9113']
```

### Appendix C: Quick-Start Execution Commands (Kind Cluster)

```powershell
# 1. Verify Kind cluster context
kubectl config current-context   # Expected: kind-testcluster

# 2. Deploy CRD, Nginx test-app, Exporter, Prometheus, and PredictiveAutoscaler CR
kubectl apply -f operator/config/crd.yaml
kubectl apply -f operator/config/demo_app.yaml
kubectl apply -f nginx-status-service.yaml
kubectl apply -f nginx-exporter.yaml
kubectl apply -f nginx-exporter-service.yaml
kubectl apply -f prometheus.yaml
kubectl apply -f operator/config/scaler.yaml

# 3. Port-forward Prometheus and test-app (separate terminals)
kubectl port-forward svc/prometheus 9090:9090
kubectl port-forward svc/test-app 8082:80

# 4. Start Python FastAPI ML Service & Live Dashboard
.\venv\Scripts\Activate.ps1
uvicorn main:app --reload

# 5. Build and run Go Kubernetes Operator (separate terminal)
cd operator
go build -o manager.exe main.go
.\manager.exe --metrics-bind-address=:8083

# 6. Observe live dashboard at http://localhost:8000 and watch scaling
kubectl get pa -w
kubectl get pods -l app=test-app -o wide -w
```
