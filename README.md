# 📺 Auditel Dataset su Couchbase

Questo progetto utilizza **Couchbase** per analizzare e gestire i dati relativi alla visione di programmi televisivi da parte di un insieme di utenti.
L’obiettivo è esplorare le abitudini di consumo televisivo tramite query mirate e dataset strutturati in formato CSV.

![divider](https://raw.githubusercontent.com/andreasbm/readme/master/assets/lines/aqua.png)

## 📂 Dataset

Il progetto include i seguenti file CSV:

* **`epg_channels.csv`** → elenco dei canali televisivi disponibili.
* **`epg_programs.csv`** → elenco dei programmi con relativo scheduling.
* **`user_demographic_features.csv`** → informazioni demografiche sugli utenti.
* **`user_preferences.csv`** → preferenze degli utenti sui canali, calcolate come rapporto tra i secondi di visione del canale e i secondi totali di visione.
* **`log2_3min_groups_clean_timeslot_wdwe.csv`** → log delle visioni:

  * `group_id` → identifica un gruppo di utenti che guardano insieme lo stesso programma.
  * `3min` → visioni più corte di 3 minuti rimosse.
  * `timeslot` → classificazione del periodo (es. *daytime*, *primetime*, ecc.).
  * `wd/we` → distinzione fra giorni feriali (*weekday = wd*) e weekend (*we*).

![divider](https://raw.githubusercontent.com/andreasbm/readme/master/assets/lines/aqua.png)

## 🔍 Query Richieste

### Q1

**Dato un programma**, trovare la lista delle visioni di quel programma fatte da **gruppi di almeno tre utenti**, riportando tutti i dati delle visioni.

### Q2

**Dato un intervallo temporale (`datainizio`, `datafine`)**, trovare il **canale più visto** (in base al numero di visioni), riportando tutti i dati del canale e il numero di visioni.

### Q3

**Dato un genere e un periodo (`datainizio`, `datafine`)**, trovare gli **utenti che NON hanno guardato** programmi di quel genere, riportando tutti i dati degli utenti.

![divider](https://raw.githubusercontent.com/andreasbm/readme/master/assets/lines/aqua.png)

## 🛠️ Ambiente di Esecuzione

Il progetto utilizza **Docker** per eseguire Couchbase.
Il servizio è configurato tramite `docker-compose.yml` con i seguenti dettagli:

### Servizio `couchbase`

* **Immagine**: `couchbase:enterprise-7.6.7`
* **Porte esposte**:

  * `8091` → Admin console & REST API
  * `8092` → Views
  * `8093` → Query (N1QL)
  * `8094` → Full Text Search
  * `8095` → Analytics
  * `8096` → Eventing
  * `11210` → Data (KV)
* **Volumi**:

  * `couchbase_data` → persistenza dei dati
  * `couchbase_config` → configurazioni del cluster
* **Credenziali di default**:

  * **Username**: `admin`
  * **Password**: `admin`
* **Bucket predefinito**: `default`

![divider](https://raw.githubusercontent.com/andreasbm/readme/master/assets/lines/aqua.png)

## 🚀 Avvio del Progetto

1. Clona il repository:

   ```bash
   git clone https://github.com/Francesco146/autidel-couchbase
   cd autidel-couchbase
   ```

2. Avvia i servizi con Docker:

   ```bash
   docker-compose up -d
   ```

3. Accedi alla console di amministrazione:
    [http://localhost:8091](http://localhost:8091)
