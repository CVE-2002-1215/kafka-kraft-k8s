# Kafka KRaft Cluster - Kubernetes Deployment

Bu dizin, Kubernetes üzerinde 3 node'lu KRaft Kafka cluster'ı ve HPA (Horizontal Pod Autoscaler) konfigürasyonlarını içerir.

## 🏗️ Mimari

```
┌─────────────────────────────────────────────────────────────────┐
│                     Kubernetes Cluster                          │
│                                                                 │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │                    kafka namespace                        │  │
│  │                                                          │  │
│  │  ┌─────────────┐ ┌─────────────┐ ┌─────────────┐        │  │
│  │  │  kafka-0    │ │  kafka-1    │ │  kafka-2    │        │  │
│  │  │  (broker+   │ │  (broker+   │ │  (broker+   │        │  │
│  │  │  controller)│ │  controller)│ │  controller)│        │  │
│  │  └─────────────┘ └─────────────┘ └─────────────┘        │  │
│  │         │               │               │                │  │
│  │         └───────────────┼───────────────┘                │  │
│  │                         │                                │  │
│  │              ┌──────────┴──────────┐                     │  │
│  │              │  kafka-bootstrap    │                     │  │
│  │              │    (Service)        │                     │  │
│  │              └──────────┬──────────┘                     │  │
│  │                         │                                │  │
│  │         ┌───────────────┼───────────────┐                │  │
│  │         │               │               │                │  │
│  │  ┌──────┴──────┐ ┌──────┴──────┐ ┌──────┴──────┐        │  │
│  │  │  Producer   │ │  Consumer   │ │  Kafka UI   │        │  │
│  │  │  (HPA)      │ │  (HPA)      │ │             │        │  │
│  │  │  1-5 pods   │ │  1-6 pods   │ │             │        │  │
│  │  └─────────────┘ └─────────────┘ └─────────────┘        │  │
│  │                                                          │  │
│  └──────────────────────────────────────────────────────────┘  │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

## 📁 Dosya Yapısı

| Dosya | Açıklama |
|-------|----------|
| `00-namespace.yaml` | Kafka namespace |
| `01-kafka-cluster.yaml` | 3 node KRaft Kafka StatefulSet |
| `02-kafka-ui.yaml` | Kafka UI Deployment |
| `03-producer.yaml` | Producer Deployment |
| `04-consumer.yaml` | Consumer Deployment |
| `05-consumer-hpa.yaml` | Consumer HPA (CPU + Memory based) |
| `06-producer-hpa.yaml` | Producer HPA (CPU based) |
| `07-load-generator.yaml` | HPA test için yük oluşturucu |
| `deploy.ps1` | PowerShell deployment script |

## 🔧 Gereksinimler

- Kubernetes cluster (minikube, kind, Docker Desktop, vs.)
- kubectl
- Docker
- Metrics Server (HPA için)

## 🚀 Kurulum

### Adım 1: Kubernetes Cluster

**Minikube (Önerilen):**
```powershell
# Minikube başlat (3 node)
minikube start --nodes=3 --memory=4096 --cpus=2

# Metrics server aktifleştir
minikube addons enable metrics-server
```

**Docker Desktop:**
```powershell
# Settings > Kubernetes > Enable Kubernetes
# Metrics server varsayılan olarak kurulu
```

### Adım 2: Deploy

**PowerShell Script ile (Önerilen):**
```powershell
cd k8s
.\deploy.ps1 -Action deploy
```

**Manuel:**
```powershell
# Image'ları build et
docker build --target producer -t kafka-producer:latest .
docker build --target consumer -t kafka-consumer:latest .

# Minikube için image'ları yükle
minikube image load kafka-producer:latest
minikube image load kafka-consumer:latest

# Kubernetes'e deploy et
kubectl apply -f k8s/00-namespace.yaml
kubectl apply -f k8s/01-kafka-cluster.yaml
kubectl apply -f k8s/02-kafka-ui.yaml

# Kafka'nın hazır olmasını bekle
kubectl wait --for=condition=ready pod -l app=kafka -n kafka --timeout=300s

kubectl apply -f k8s/03-producer.yaml
kubectl apply -f k8s/04-consumer.yaml
kubectl apply -f k8s/05-consumer-hpa.yaml
kubectl apply -f k8s/06-producer-hpa.yaml
kubectl apply -f k8s/07-load-generator.yaml
```

## 📊 HPA Testi

### 1. Durumu İzle

**Terminal 1 - HPA:**
```powershell
kubectl get hpa -n kafka -w
```

**Terminal 2 - Pods:**
```powershell
kubectl get pods -n kafka -w
```

### 2. Yük Oluştur

```powershell
# Load generator'ı aktifleştir
kubectl scale deployment load-generator -n kafka --replicas=5
```

### 3. Sonuçları Gözlemle

HPA, CPU kullanımına göre consumer pod'larını otomatik olarak scale edecek:

```
NAME                 REFERENCE                   TARGETS   MINPODS   MAXPODS   REPLICAS
kafka-consumer-hpa   Deployment/kafka-consumer   65%/50%   1         6         3
```

### 4. Testi Durdur

```powershell
kubectl scale deployment load-generator -n kafka --replicas=0
```

## 🖥️ Kafka UI Erişimi

**Minikube:**
```powershell
minikube service kafka-ui -n kafka
```

**NodePort:**
```powershell
# Port'u bul
kubectl get svc kafka-ui -n kafka

# http://localhost:<NodePort>
```

**Port Forward:**
```powershell
kubectl port-forward svc/kafka-ui 8080:8080 -n kafka
# http://localhost:8080
```

## 📈 İzleme Komutları

```powershell
# Cluster durumu
.\deploy.ps1 -Action status

# Pod logları
kubectl logs -f deployment/kafka-producer -n kafka
kubectl logs -f deployment/kafka-consumer -n kafka

# Kafka broker logları
kubectl logs -f kafka-0 -n kafka

# HPA durumu
kubectl describe hpa kafka-consumer-hpa -n kafka

# Resource kullanımı
kubectl top pods -n kafka
```

## 🛑 Silme

```powershell
.\deploy.ps1 -Action delete

# veya manuel
kubectl delete namespace kafka
```

## ⚙️ HPA Ayarları

### Consumer HPA (`05-consumer-hpa.yaml`)

| Parametre | Değer | Açıklama |
|-----------|-------|----------|
| minReplicas | 1 | Minimum pod sayısı |
| maxReplicas | 6 | Maximum pod sayısı (partition sayısına eşit) |
| CPU Target | 50% | Scale trigger eşiği |
| Memory Target | 70% | Scale trigger eşiği |
| Scale Up | 15s | Hızlı scale up |
| Scale Down | 60s | Yavaş scale down (stabilizasyon) |

### Producer HPA (`06-producer-hpa.yaml`)

| Parametre | Değer | Açıklama |
|-----------|-------|----------|
| minReplicas | 1 | Minimum pod sayısı |
| maxReplicas | 5 | Maximum pod sayısı |
| CPU Target | 60% | Scale trigger eşiği |
| Scale Up | 30s | Scale up periyodu |
| Scale Down | 120s | Scale down stabilizasyonu |

## 🔍 Sorun Giderme

### Kafka Pod'ları Başlamıyor

```powershell
# Pod durumunu kontrol et
kubectl describe pod kafka-0 -n kafka

# Logları kontrol et
kubectl logs kafka-0 -n kafka
```

### HPA "Unknown" Gösteriyor

```powershell
# Metrics server durumu
kubectl get deployment metrics-server -n kube-system

# Metrics server kurulumu
kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/latest/download/components.yaml

# Minikube için
minikube addons enable metrics-server
```

### PVC Pending

```powershell
# StorageClass kontrol et
kubectl get storageclass

# Minikube için
minikube addons enable default-storageclass
minikube addons enable storage-provisioner
```

## 📚 Kaynaklar

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Kubernetes HPA](https://kubernetes.io/docs/tasks/run-application/horizontal-pod-autoscale/)
- [KRaft Mode](https://kafka.apache.org/documentation/#kraft)

