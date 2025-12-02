# Kafka KRaft Cluster - Kubernetes Deployment Script
# PowerShell script for Windows

param(
    [Parameter(Mandatory=$false)]
    [ValidateSet("deploy", "delete", "status", "build", "hpa-test")]
    [string]$Action = "deploy"
)

$ErrorActionPreference = "Stop"

function Write-Header {
    param([string]$Message)
    Write-Host "`n============================================================" -ForegroundColor Cyan
    Write-Host $Message -ForegroundColor Cyan
    Write-Host "============================================================`n" -ForegroundColor Cyan
}

function Build-Images {
    Write-Header "Docker Image'ları Build Ediliyor..."
    
    Set-Location $PSScriptRoot\..
    
    # Producer image
    Write-Host "Building kafka-producer image..." -ForegroundColor Yellow
    docker build --target producer -t kafka-producer:latest .
    
    # Consumer image  
    Write-Host "Building kafka-consumer image..." -ForegroundColor Yellow
    docker build --target consumer -t kafka-consumer:latest .
    
    Write-Host "`n✅ Image'lar başarıyla build edildi!" -ForegroundColor Green
    
    # Minikube için image'ları yükle
    if (Get-Command minikube -ErrorAction SilentlyContinue) {
        Write-Host "`nMinikube tespit edildi. Image'lar minikube'a yükleniyor..." -ForegroundColor Yellow
        minikube image load kafka-producer:latest
        minikube image load kafka-consumer:latest
        Write-Host "✅ Image'lar minikube'a yüklendi!" -ForegroundColor Green
    }
}

function Deploy-Kafka {
    Write-Header "Kafka Cluster Kubernetes'e Deploy Ediliyor..."
    
    # Metrics Server kontrolü
    Write-Host "Metrics Server kontrol ediliyor..." -ForegroundColor Yellow
    $metricsServer = kubectl get deployment metrics-server -n kube-system 2>$null
    if (-not $metricsServer) {
        Write-Host "⚠️  Metrics Server bulunamadı. HPA için gerekli!" -ForegroundColor Yellow
        Write-Host "Minikube için: minikube addons enable metrics-server" -ForegroundColor Yellow
        Write-Host "Manuel kurulum: kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/latest/download/components.yaml" -ForegroundColor Yellow
    }
    
    Set-Location $PSScriptRoot
    
    # Apply all manifests
    Write-Host "`nNamespace oluşturuluyor..." -ForegroundColor Yellow
    kubectl apply -f 00-namespace.yaml
    
    Write-Host "Kafka Cluster deploy ediliyor..." -ForegroundColor Yellow
    kubectl apply -f 01-kafka-cluster.yaml
    
    Write-Host "Kafka UI deploy ediliyor..." -ForegroundColor Yellow
    kubectl apply -f 02-kafka-ui.yaml
    
    Write-Host "`n⏳ Kafka cluster'ın hazır olması bekleniyor (bu 2-3 dakika sürebilir)..." -ForegroundColor Yellow
    kubectl wait --for=condition=ready pod -l app=kafka -n kafka --timeout=300s
    
    Write-Host "`nProducer deploy ediliyor..." -ForegroundColor Yellow
    kubectl apply -f 03-producer.yaml
    
    Write-Host "Consumer deploy ediliyor..." -ForegroundColor Yellow
    kubectl apply -f 04-consumer.yaml
    
    Write-Host "HPA'lar oluşturuluyor..." -ForegroundColor Yellow
    kubectl apply -f 05-consumer-hpa.yaml
    kubectl apply -f 06-producer-hpa.yaml
    kubectl apply -f 07-load-generator.yaml
    
    Write-Host "`n✅ Deployment tamamlandı!" -ForegroundColor Green
    
    Get-Status
}

function Delete-Kafka {
    Write-Header "Kafka Cluster Siliniyor..."
    
    Set-Location $PSScriptRoot
    
    kubectl delete -f . --ignore-not-found
    kubectl delete namespace kafka --ignore-not-found
    
    Write-Host "`n✅ Kafka cluster silindi!" -ForegroundColor Green
}

function Get-Status {
    Write-Header "Cluster Durumu"
    
    Write-Host "📦 Pods:" -ForegroundColor Yellow
    kubectl get pods -n kafka -o wide
    
    Write-Host "`n🔌 Services:" -ForegroundColor Yellow
    kubectl get svc -n kafka
    
    Write-Host "`n📊 HPA Status:" -ForegroundColor Yellow
    kubectl get hpa -n kafka
    
    Write-Host "`n💾 PVC Status:" -ForegroundColor Yellow
    kubectl get pvc -n kafka
    
    # Kafka UI NodePort
    $kafkaUiPort = kubectl get svc kafka-ui -n kafka -o jsonpath='{.spec.ports[0].nodePort}' 2>$null
    if ($kafkaUiPort) {
        Write-Host "`n🖥️  Kafka UI: http://localhost:$kafkaUiPort" -ForegroundColor Cyan
    }
}

function Test-HPA {
    Write-Header "HPA Test - Yük Oluşturuluyor..."
    
    Write-Host "Load generator'ı 5 replica'ya scale ediliyor..." -ForegroundColor Yellow
    kubectl scale deployment load-generator -n kafka --replicas=5
    
    Write-Host "`nHPA'yı izlemek için yeni bir terminal'de şu komutu çalıştırın:" -ForegroundColor Cyan
    Write-Host "kubectl get hpa -n kafka -w" -ForegroundColor White
    
    Write-Host "`nPod'ları izlemek için:" -ForegroundColor Cyan  
    Write-Host "kubectl get pods -n kafka -w" -ForegroundColor White
    
    Write-Host "`n⚠️  Testi durdurmak için:" -ForegroundColor Yellow
    Write-Host "kubectl scale deployment load-generator -n kafka --replicas=0" -ForegroundColor White
}

# Main
switch ($Action) {
    "build" { Build-Images }
    "deploy" { 
        Build-Images
        Deploy-Kafka 
    }
    "delete" { Delete-Kafka }
    "status" { Get-Status }
    "hpa-test" { Test-HPA }
}

