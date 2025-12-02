# Kafka KRaft Mode - Docker & Kubernetes Test Ortamı

Bu proje, **Apache Kafka 4.1.1** ile **KRaft (Kafka Raft)** modunu test etmek için hazırlanmıştır. Zookeeper'a ihtiyaç duymadan çalışan modern Kafka yapılandırmasını hem Docker hem de Kubernetes ortamında deneyebilirsiniz.

## 📋 İçindekiler

- [Özellikler](#-özellikler)
- [Gereksinimler](#-gereksinimler)
- [Proje Yapısı](#-proje-yapısı)
- [Bölüm 1: Docker ile Çalıştırma](#-bölüm-1-docker-ile-çalıştırma)
- [Bölüm 2: Kubernetes ile Çalıştırma](#-bölüm-2-kubernetes-ile-çalıştırma)
- [HPA (Horizontal Pod Autoscaler)](#-hpa-horizontal-pod-autoscaler)
- [Sorun Giderme](#-sorun-giderme)
- [KRaft vs Zookeeper](#-kraft-vs-zookeeper)

---

## ✨ Özellikler

- ✅ **Apache Kafka 4.1.1** (En güncel sürüm)
- ✅ **KRaft Mode** - Zookeeper'sız çalışma
- ✅ **Go Producer/Consumer** - Örnek uygulama
- ✅ **Docker Compose** - Tek komutla local kurulum
- ✅ **Kubernetes** - 3 node'lu cluster
- ✅ **HPA** - Otomatik pod scaling
- ✅ **Kafka UI** - Web arayüzü ile izleme

---

## 🔧 Gereksinimler

### Docker için:
- Docker Desktop
- Go 1.21+ (local geliştirme için)

### Kubernetes için:
- Docker Desktop
- kind (Kubernetes in Docker)
- kubectl

---

## 📁 Proje Yapısı

```
kafka 4.0 test/
├── docker-compose.yml          # Docker Compose yapılandırması
├── Dockerfile                  # Multi-stage Go build
├── go.mod                      # Go module
├── go.sum                      # Go dependencies
├── README.md                   # Bu dosya
│
├── pkg/
│   └── helper/
│       └── helper.go           # Kafka config ve utility fonksiyonları
│
├── cmd/
│   ├── producer/
│   │   └── main.go             # Kafka Producer uygulaması
│   └── consumer/
│       └── main.go             # Kafka Consumer uygulaması
│
└── k8s/                        # Kubernetes manifests
    ├── kind-config.yaml        # 3 node kind cluster config
    ├── 00-namespace.yaml       # kafka namespace
    ├── 01-kafka-cluster.yaml   # 3 broker KRaft StatefulSet
    ├── 02-kafka-ui.yaml        # Kafka UI Deployment
    ├── 03-producer.yaml        # Producer Deployment
    ├── 04-consumer.yaml        # Consumer Deployment
    ├── 05-consumer-hpa.yaml    # Consumer HPA
    ├── 06-producer-hpa.yaml    # Producer HPA
    ├── 07-load-generator.yaml  # Yük testi için
    ├── deploy.ps1              # PowerShell deployment script
    └── README.md               # K8s detaylı dokümantasyon
```

---

## 🐳 Bölüm 1: Docker ile Çalıştırma

Docker Compose ile tek Kafka broker'lı basit kurulum.

### Adım 1: Kafka'yı Başlat

```powershell
docker-compose up -d
```

### Adım 2: Durumu Kontrol Et

```powershell
docker-compose ps
```

Çıktı:
```
NAME          IMAGE                  STATUS                   PORTS
kafka-kraft   apache/kafka:4.1.1     Up (healthy)            9092, 9094
kafka-ui      provectuslabs/kafka-ui Up                      8080
```

### Adım 3: Go Bağımlılıklarını İndir

```powershell
go mod tidy
```

### Adım 4: Consumer'ı Başlat (Terminal 1)

```powershell
go run ./cmd/consumer
```

### Adım 5: Producer'ı Başlat (Terminal 2)

```powershell
go run ./cmd/producer
```

### Kafka UI

Tarayıcıdan aç: **http://localhost:8080**

### Docker'ı Durdur

```powershell
docker-compose down -v
```

---

## ☸️ Bölüm 2: Kubernetes ile Çalıştırma

3 node'lu (1 control-plane + 3 worker) Kubernetes cluster üzerinde 3 broker'lı Kafka cluster.

### Mimari

```
┌─────────────────────────────────────────────────────────────────┐
│                  kind Kubernetes Cluster                        │
│         (1 control-plane + 3 worker nodes)                      │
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

### Adım 1: kind Kurulumu

```powershell
winget install Kubernetes.kind
```

> ⚠️ Kurulumdan sonra terminali yeniden başlat veya PATH'i güncelle:
> ```powershell
> $env:Path = [System.Environment]::GetEnvironmentVariable("Path","Machine") + ";" + [System.Environment]::GetEnvironmentVariable("Path","User")
> ```

### Adım 2: 3 Node'lu Kubernetes Cluster Oluştur

```powershell
kind create cluster --config k8s/kind-config.yaml
```

Çıktı:
```
Creating cluster "kafka-cluster" ...
 ✓ Ensuring node image (kindest/node:v1.34.0)
 ✓ Preparing nodes 📦 📦 📦 📦
 ✓ Writing configuration 📜
 ✓ Starting control-plane 🕹️
 ✓ Installing CNI 🔌
 ✓ Installing StorageClass 💾
 ✓ Joining worker nodes 🚜
```

### Adım 3: Node'ları Kontrol Et

```powershell
kubectl get nodes
```

Çıktı:
```
NAME                          STATUS   ROLES           AGE   VERSION
kafka-cluster-control-plane   Ready    control-plane   1m    v1.34.0
kafka-cluster-worker          Ready    <none>          1m    v1.34.0
kafka-cluster-worker2         Ready    <none>          1m    v1.34.0
kafka-cluster-worker3         Ready    <none>          1m    v1.34.0
```

### Adım 4: Metrics Server Kur (HPA için)

```powershell
kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/latest/download/components.yaml

# kind için TLS patch
kubectl patch deployment metrics-server -n kube-system --type='json' -p='[{"op": "add", "path": "/spec/template/spec/containers/0/args/-", "value": "--kubelet-insecure-tls"}]'
```

### Adım 5: Docker Image'ları Build Et

```powershell
# Producer image
docker build --target producer -t kafka-producer:latest .

# Consumer image
docker build --target consumer -t kafka-consumer:latest .
```

### Adım 6: Image'ları kind Cluster'a Yükle

```powershell
kind load docker-image kafka-producer:latest kafka-consumer:latest --name kafka-cluster
```

### Adım 7: Kafka Cluster'ı Deploy Et

```powershell
# Namespace
kubectl apply -f k8s/00-namespace.yaml

# Kafka StatefulSet (3 broker)
kubectl apply -f k8s/01-kafka-cluster.yaml

# Kafka'nın hazır olmasını bekle (~1-2 dakika)
kubectl wait --for=condition=ready pod -l app=kafka -n kafka --timeout=300s
```

### Adım 8: Diğer Bileşenleri Deploy Et

```powershell
kubectl apply -f k8s/02-kafka-ui.yaml
kubectl apply -f k8s/03-producer.yaml
kubectl apply -f k8s/04-consumer.yaml
kubectl apply -f k8s/05-consumer-hpa.yaml
kubectl apply -f k8s/06-producer-hpa.yaml
kubectl apply -f k8s/07-load-generator.yaml
```

### Adım 9: Durumu Kontrol Et

```powershell
kubectl get pods -n kafka
```

Çıktı:
```
NAME                              READY   STATUS    RESTARTS   AGE
kafka-0                           1/1     Running   0          2m
kafka-1                           1/1     Running   0          2m
kafka-2                           1/1     Running   0          2m
kafka-consumer-xxx                1/1     Running   0          1m
kafka-producer-xxx                1/1     Running   0          1m
kafka-ui-xxx                      1/1     Running   0          1m
```

### Adım 10: Kafka UI'a Erişim

```powershell
kubectl port-forward svc/kafka-ui 8080:8080 -n kafka
```

Tarayıcıdan aç: **http://localhost:8080**

### Logları İzle

```powershell
# Producer logları
kubectl logs -f deployment/kafka-producer -n kafka

# Consumer logları
kubectl logs -f deployment/kafka-consumer -n kafka
```

### Cluster'ı Sil

```powershell
kind delete cluster --name kafka-cluster
```

---

## 📈 HPA (Horizontal Pod Autoscaler)

HPA, CPU/Memory kullanımına göre pod sayısını otomatik ayarlar.

### HPA Durumunu Görüntüle

```powershell
kubectl get hpa -n kafka
```

Çıktı:
```
NAME                 REFERENCE                   TARGETS              MINPODS   MAXPODS   REPLICAS
kafka-consumer-hpa   Deployment/kafka-consumer   cpu: 6%/50%          1         6         1
kafka-producer-hpa   Deployment/kafka-producer   cpu: 2%/60%          1         5         1
```

### HPA Konfigürasyonu

| HPA | Min | Max | CPU Target | Memory Target |
|-----|-----|-----|------------|---------------|
| Consumer | 1 | 6 | 50% | 70% |
| Producer | 1 | 5 | 60% | - |

### HPA Testi

```powershell
# Terminal 1 - HPA izle
kubectl get hpa -n kafka -w

# Terminal 2 - Pod'ları izle
kubectl get pods -n kafka -w

# Terminal 3 - Yük oluştur
kubectl scale deployment load-generator -n kafka --replicas=5

# Testi durdur
kubectl scale deployment load-generator -n kafka --replicas=0
```

> **Not:** CPU threshold'a ulaştığında Consumer pod'ları 1'den 6'ya kadar otomatik scale olur.

---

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
# Metrics server kontrol et
kubectl get deployment metrics-server -n kube-system

# Pod metrics'i kontrol et
kubectl top pods -n kafka
```

### DNS Çözümleme Hatası

Kafka pod'ları birbirini bulamıyorsa, headless service'te `publishNotReadyAddresses: true` olduğundan emin olun.

### Docker Image Bulunamıyor

```powershell
# Image'ları kind'a yükle
kind load docker-image kafka-producer:latest --name kafka-cluster
kind load docker-image kafka-consumer:latest --name kafka-cluster
```

---

## 📚 KRaft vs Zookeeper

| Özellik | Zookeeper Mode | KRaft Mode |
|---------|---------------|------------|
| Metadata Yönetimi | Zookeeper | Kafka (built-in) |
| Ek Servis | Zookeeper gerekli | Gereksiz |
| Kurulum Karmaşıklığı | Yüksek | Düşük |
| Performans | İyi | Daha iyi |
| Failover Süresi | Yavaş | Hızlı |
| Kafka Sürümü | Tüm sürümler | 3.3+ (production-ready) |

### KRaft Avantajları

1. **Basit Mimari** - Zookeeper cluster'ı yönetmeye gerek yok
2. **Daha Hızlı Recovery** - Controller failover süresi azaldı
3. **Ölçeklenebilirlik** - Partition sayısı limiti kalktı
4. **Kolay Operasyon** - Tek sistem, tek monitoring

---

## 🔗 Faydalı Linkler

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [KRaft Mode Documentation](https://kafka.apache.org/documentation/#kraft)
- [segmentio/kafka-go](https://github.com/segmentio/kafka-go)
- [kind - Kubernetes in Docker](https://kind.sigs.k8s.io/)

---

## 📄 Lisans

MIT License
