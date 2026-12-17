# Real-Time Flight Radar Pipeline

OpenSky Network-dən real vaxtda təyyarə mövqe məlumatlarını toplayan, Apache Kafka və Apache Spark Streaming ilə emal edən, PostgreSQL-də saxlayan və FastAPI, Leaflet və Metabase vasitəsilə vizuallaşdıran Docker əsaslı data mühəndisliyi layihəsi.

Layihənin əsas məqsədi real vaxtlı məlumat axını üçün tam işlək bir pipeline qurmaq, streaming konsepsiyalarını praktik nümunə ilə göstərmək və data keyfiyyəti, monitorinq və avtomatik texniki qulluq mərhələlərini bir araya gətirməkdir.

## Əsas Xüsusiyyətlər

- OpenSky Network API-dən Azərbaycan ətrafı və Cənubi Qafqaz bölgəsi üçün 30 saniyəlik intervalla məlumat toplama
- OAuth2 autentifikasiyası dəstəyi; credential verilmədikdə anonim rejim
- Kafka vasitəsilə məlumatın asinxron və tolerqlı ötürülməsi
- Spark Structured Streaming ilə real vaxtlı emal
- `icao24` üzrə son mövqe məlumatının PostgreSQL-də saxlanması
- Bir dəqiqəlik uçuş KPI-larının yaradılması
- Vertical-rate anomaliyalarının aşkarlanması
- FastAPI və Leaflet ilə canlı xəritə
- Metabase ilə analitik dashboard
- Apache Airflow ilə data sağlamlığı və texniki yoxlamalar
- Docker Compose ilə bütün komponentlərin vahid şəkildə işə salınması

## Arxitektura

```mermaid
flowchart LR
    O[OpenSky Network API] --> P[Python Producer]
    P -->|icao24 JSON mesajları| K[Apache Kafka]
    K --> S[Apache Spark Structured Streaming]
    S -->|foreachBatch upsert| PG[(PostgreSQL)]
    PG --> F[FastAPI]
    F --> L[Leaflet Flight Map]
    PG --> M[Metabase Dashboard]
    A[Apache Airflow] -->|Sağlamlıq və təmizləmə| PG

    subgraph Docker Compose
        P
        K
        S
        PG
        F
        M
        A
    end
```

### Məlumat Axını

1. Producer OpenSky Network `/api/states/all` endpointinə sorğu göndərir.
2. Bounding-box daxilindəki təyyarə məlumatları JSON formatına çevrilir.
3. Hər təyyarə üçün ayrı Kafka mesajı yaradılır və `icao24` partition key kimi istifadə olunur.
4. Spark Streaming iki paralel əməliyyat aparır:
   - `aircraft_latest` üçün hər təyyarənin ən son mövqeyini saxlayır.
   - `flight_metrics_1min` üçün bir dəqiqəlik window aggregate hesablayır.
5. FastAPI `/api/aircraft` endpointi mövcud uçuşların son 2 dəqiqəlik mövqelərini qaytarır.
6. Leaflet UI hər 5 saniyədə bir API-yə sorğu göndərərək xəritəni yeniləyir.
7. Metabase PostgreSQL üzərindən analitika və dashboard təqdim edir.
8. Airflow hər 10 dəqiqədə bir data yeniliyi, koordinat və texniki qulluq yoxlamaları aparır.

## Texnologiyalar

| Komponent | Texnologiya | Rol |
|---|---|---|
| Data mənbəyi | OpenSky Network API | Real vaxtda ADS-B təyyarə mövqe məlumatları |
| Producer | Python, Requests, Confluent Kafka | API məlumatını normalize edib Kafka-ya göndərir |
| Mesaj brokeri | Apache Kafka 3.8 | Producer və Spark arasında event stream |
| Streaming emal | Apache Spark 3.5 | Streaming transformasiya, window agregasiya və upsert |
| Data warehouse | PostgreSQL 16 | Cari vəziyyət və 1 dəqiqəlik metriklər |
| Web API | FastAPI, Uvicorn | Aircraft məlumatı üçün REST endpoint |
| Xəritə UI | Leaflet, OpenStreetMap | Uçuşların canlı xəritə üzrə göstərilməsi |
| BI | Metabase | Analitik dashboard və vizuallaşdırma |
| Orkestrasiya | Apache Airflow 3.1 | Sağlamlıq və texniki qulluq yoxlamaları |
| İnfrastruktur | Docker Compose | Bütün servislərin lokal idarə olunması |

## Server və Portlar

| Xidmət | Port | Quraşdırmadan sonra |
|---|---:|---|
| Leaflet / FastAPI UI | `8000` | `http://localhost:8000` |
| Metabase | `3000` | `http://localhost:3000` |
| Airflow | `8080` | `http://localhost:8080` |
| PostgreSQL | `5432` | Yerli database klienti üçün |
| Kafka | `9092` | Yerli Kafka klienti üçün |

## Layihə Strukturunun İzahı

```text
.
├── app/
│   ├── main.py                 # FastAPI API və Leaflet statik faylları
│   ├── static/index.html       # Canlı təyyarə xəritəsi
│   ├── Dockerfile
│   └── requirements.txt
├── producer/
│   ├── producer.py             # OpenSky API producer
│   ├── Dockerfile
│   └── requirements.txt
├── spark/
│   ├── stream_job.py           # Spark streaming emal işi
│   └── Dockerfile
├── dags/
│   └── flights_maintenance.py  # Airflow yoxlama və təmizləmə DAG-ı
├── docs/
│   └── screenshots/            # Layihə demosu üçün skrinşotlar
├── init.sql                    # PostgreSQL cədvəlləri və indekslər
├── docker-compose.yml          # Bütün xidmətlərin konfiqurasiyası
├── .env                        # Lokaldakı mühit dəyişənləri
└── README.md
```

## Docker ilə Quraşdırma

### 1. Tələblər

- Docker Desktop və Docker Compose
- İnternet bağlantısı
- İstəyə görə OpenSky Network hesabından OAuth2 credential

### 2. Mühit Dəyişənləri

Repo kökündə `.env` faylı yaradın:

```env
OPENSKY_CLIENT_ID=
OPENSKY_CLIENT_SECRET=
KAFKA_TOPIC=aircraft_state_v1
POLL_SECONDS=30

LAMIN=38.0
LAMAX=42.5
LOMIN=44.0
LOMAX=52.0
```

`OPENSKY_CLIENT_ID` və `OPENSKY_CLIENT_SECRET` boş buraxıldıqda producer OpenSky API-ni anonim rejimdə istifadə edir. Credentials əlavə olunarsa, üzərinə avto rejimdə Bearer token alınır və təxminən token müddətinin bitməsinə 30 saniyə qalmış yenilənir.

### 3. Konteynerləri İşə Salmaq

```powershell
cd C:\Users\mehem\flights-project
docker compose up -d --build
```

### 4. Servislərin Statusu

```powershell
docker compose ps
docker compose logs -f producer spark-stream
```

### 5. İnterfeyslər

- Xəritə: `http://localhost:8000`
- Metabase: `http://localhost:3000`
- Airflow: `http://localhost:8080`

İlk başlatmadan sonra Spark Streaming üçün bir neçə dövrün (təxminən 30–60 saniyə) tamamlanması lazım ola bilər.

## PostgreSQL Cədvəlləri

### `aircraft_latest`

Hər təyyarə üçün ən son mövqe məlumatını saxlayır:

- `icao24`: təyyarənin unikal ICAO24 identifikatoru
- `callsign`: uçuş çağırış işarəsi
- `origin_country`: təyyarə registrasiya ölkəsi
- `time_position`: mövqenin ölçüldüyü zaman
- `last_contact`: OpenSky ilə son əlaqə vaxtı
- `longitude`, `latitude`: coğrafi koordinatlar
- `baro_altitude`, `geo_altitude`: təzyiq və geodezik hündürlük
- `on_ground`: yer səviyyəsində olub-olmaması
- `velocity`: sürət
- `true_track`: hərəkət istiqaməti
- `vertical_rate`: şaquli sürət
- `squawk`: transponder kodu
- `last_update`: PostgreSQL yazılma zamanı

### `flight_metrics_1min`

Bir dəqiqəlik Spark window-ları üzrə uçuş metriklərini saxlayır:

- `window_start`, `window_end`: UTC zaman pəncərəsi
- `active_flights`: aktiv təyyarə sayı
- `avg_altitude`: orta təzyiq hündürlüyü
- `avg_velocity`: orta sürət
- `anomaly_count`: vertical-rate həddini keçən təyyarə sayı

## Dizayn Qərarləri

### 1. Partition key olaraq `icao24`

Hər uçuşun mesajları eyni təyyarə identifikatoruna görə eyni partition-a göndərilə bilər. Bu, Spark işlənməsində təyyarələrin ardıcıllığını daha yaxşı saxlayır və gələcək paralel partition ssenarilərini sadələşdirir.

### 2. Event time və ingested time

Mesaj yaradılan zaman `ingest_ts` kimi əlavə olunur və Spark-da event time olaraq istifadə edilir. Bu, 2 dəqiqəlik watermark ilə gecikmiş mesajların idarə olunmasına imkan verir.

### 3. `foreachBatch` və `ON CONFLICT`

Spark hər batch-i PostgreSQL-də `foreachBatch` ilə yazır. UPSERT əməliyyatı eyni `icao24` və ya `window_start` dəstəkləyərək təkrar batch olduğu halda təkrar yazmanı qarşısını alır. Beləliklə, yazma idempotent və xəta bərpasına uyğun olur.

### 4. Ayrı cədvəllər

`aircraft_latest` xəritə üçün son cari vəziyyət, `flight_metrics_1min` isə analitik KPI-lar üçün təyin olunub. Ayrı saxlama sıx mövqe yazmalarını dashboard sorğularına qarışdırmadan cari uçuşları sürətli göstərəcək şəkildə serverləşdirir.

### 5. Kritik məlumat məhdudiyyəti

OpenSky API kredit və çağırış limitlərinə tabedir. Layihə bounding-box-u müəyyən dərəcədə kiçildiyinə görə data çağırışı məhdudlaşdırılmış olur:

```text
latitude:  38.0-dan 42.5-ə qədər
longitude: 44.0-dan 52.0-ə qədər

Təxminən sahə:
(42.5 - 38.0) × (52.0 - 44.0) = 36 kvadrat dərəcə
```

Hazırda üçüncü tərəf API və Docker resurslarına görə bu, 24.5 kvadrat dərəcə və ya daha kiçik məqsəd bölgəsini aparır.

### 6. Anomaliya həddi

Spark-da şaquli sürətin mütləq dəyəri `20 m/s`-dən böyük olan təyyarələr bir dəqiqəlik window-da anomaliya sayılır. Bu dəyər ilkin praktik hədddir və real data statistikası toplandıqdan sonra yenidən tənzimlənə bilər.

## Airflow Sağlamlıq Yoxlamaları

`flights_maintenance` DAG-ı hər 10 dəqiqədə bir işə düşür:

- `aircraft_latest` məlumatının son 5 dəqiqə ərzində yenilənməsini yoxlayır
- `flight_metrics_1min` məlumatının son 5 dəqiqə ərzində yenilənməsini yoxlayır
- Latitude və longitude dəyərlərinin mümkün diapazonda olduğunu yoxlayır
- 7 gündən köhnə bir dəqiqəlik metrikləri təmizləyir

Bu layihənin standart halında Airflow data yoxlamaları PostgreSQL `flights_pg` connection nöqtəsi vasitəsilə aparır.

## Kafka və Spark Yoxlama Komandaları

Kafka topic mövcudluğunu yoxlamaq üçün:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
```

Topic mesajlarını izləmək üçün:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic aircraft_state_v1 --from-beginning
```

Spark loglarını izləmək üçün:

```powershell
docker compose logs -f spark-stream
```

## API Endpointləri

| Method | Endpoint | İzah |
|---|---|---|
| `GET` | `/` | Leaflet canlı uçuş xəritəsi |
| `GET` | `/api/aircraft` | Son 2 dəqiqəyə aiddir, yer üzündə olmayan uçuşlar |

Mövqe yoxdur və ya koordinatlar boş olan uçuşlar API nəticəsinə daxil edilmir.

## Demo Skrinşotları

### Leaflet Canlı Uçuş Xəritəsi

![Leaflet canlı uçuş xəritəsi](docs/leaflet%20map.png)

### Metabase Dashboard

![Metabase dashboard 1](docs/metabase-1.png)

![Metabase dashboard 2](docs/metabase-2.png)

### Apache Airflow

![Airflow DAG run-ları](docs/airflow%20dagruns.png)

### Docker Compose

![Docker Compose servis statusu](docs/docker%20ps.png)

## Məhdudiyyətlər

- Xəritə təxmini mövqe və şərtili real vaxt məlumatıdır; uçuş planlaşdırma və təhlükəsizlik üçün istifadə olunmamalıdır.
- OpenSky API-lərində kredit limiti, çağırış frekansı və regional əhatə məhdudiyyətləri var.
- Producer hər poll zamanı ən son mesajı göndərir; bu, bütün tarixçəni deyil, cari snapshot-u təqdim edir.
- Leaflet yalnız sonuncu mövqəni saxlayır; mövqe cədvəlləri və uçuş izi hazır implementasiya daxilində yoxdur.
- Spark timestamp-ləri UTC, UI tarixləri isə brauzerin yerli vaxt quruluşuna görə göstərilir.
- Metabase, PostgreSQL və Airflow üçün ilk dəfə işə saldıqda müvafiq istifadəçi məlumatlarının konfiqurasiyası tələb oluna bilər.

## Layihəni Dayandırmaq

Konteynerləri dayandırmaq:

```powershell
docker compose stop
```

Konteynerləri və şəbəkələri silmək:

```powershell
docker compose down
```

PostgreSQL, Spark checkpoint və Metabase məlumatlarını da silmək üçün:

```powershell
docker compose down -v
```

## Təhlükəsizlik

- `.env` faylını Git-ə commit etməyin.
- OpenSky credential-larını yalnız lokaldakı `.env` faylında saxlayın.
- PostgreSQL və Airflow üçün standart development parollarını yalnız lokal development mühitində istifadə edin.
- Public deployment üçün ayrı database istifadəçiləri, secret manager və HTTPS tələb olunur.

## Növbəti Genişləndirmə Mərhələləri

- Kafka healthcheck və PostgreSQL readiness dəstəyi
- `icao24` tarixçə cədvəli və uçuş izi (trail)
- FastAPI `/api/metrics`, `/api/aircraft/{icao24}/trail` və `/health` endpointləri
- Spark üçün çox partition-lu Kafka topic
- React + Vite və react-leaflet əsaslı yeni UI
- Producer və API üçün pytest testləri
- Aşağı və yüksək hədd statistikasına əsaslanan anomaliya threshold optimizasiyası
