(ns datahike-migration.core
  (:gen-class)
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.pprint :as pprint]
            [clojure.string :as str]
            [datahike.api :as d]
            [konserve.core :as k]
            [konserve-jdbc.core :as k-jdbc])
  (:import (java.util.zip GZIPInputStream GZIPOutputStream)))

(defn sqlite-tables
  "Returns a vector of user table names in the SQLite database at dbname."
  [dbname]
  (let [url (str "jdbc:sqlite:" dbname)
        sql (str "SELECT name FROM sqlite_master "
                 "WHERE type = 'table' AND name NOT LIKE 'sqlite_%' "
                 "ORDER BY name")]
    (with-open [conn (java.sql.DriverManager/getConnection url)
                stmt (.createStatement conn)
                rs (.executeQuery stmt sql)]
      (loop [tables []]
        (if (.next rs)
          (recur (conj tables (.getString rs 1)))
          tables)))))

(defn detect-table
  "Returns the konserve table name in the SQLite database at dbname."
  [dbname]
  (let [tables (sqlite-tables dbname)]
    (cond
      (some #{"konserve"} tables) "konserve"
      (seq tables) (first tables)
      :else (throw (ex-info "No tables found in SQLite database"
                            {:dbname dbname})))))

(defn derive-db-config
  "Inspects a Datahike SQLite3 database at dbname and derives the complete
  Datahike config map needed to connect for reading and writing.
  Optional opts map supports :table and :branch."
  ([dbname]
   (derive-db-config dbname {}))
  ([dbname opts]
   (when-not (.exists (io/file dbname))
     (throw (ex-info "SQLite database file does not exist"
                     {:dbname dbname})))
   (let [table (or (:table opts) (detect-table dbname))
         store-cfg (cond-> {:backend :jdbc
                            :dbtype "sqlite"
                            :dbname dbname}
                     (and table (not= table "konserve"))
                     (assoc :table table))
         store (k-jdbc/connect-store store-cfg)]
     (try
       (let [branches (k/get store :branches nil {:sync? true})
             branch (or (:branch opts)
                        (when (contains? branches :db) :db)
                        (first branches)
                        :db)
             root (k/get store branch nil {:sync? true})
             stored-cfg (:config root)]
         (when-not stored-cfg
           (throw (ex-info "No Datahike :config found in konserve store"
                           {:dbname dbname
                            :table table
                            :branch branch})))
         (cond-> (-> stored-cfg
                     (dissoc :initial-tx)
                     (update :store merge store-cfg))
           (not= branch :db) (assoc :branch branch)))
       (finally
         (k-jdbc/release-pool! store-cfg :force? true))))))

(defn- system-attr? [a]
  (when (keyword? a)
    (let [ns-str (namespace a)]
      (or (= ns-str "db")
          (and ns-str (str/starts-with? ns-str "db."))))))

(defn- resolve-attr [db a]
  (if (keyword? a)
    a
    (get (:ref-ident-map db) a)))

(def ^:private schema-keys
  [:db/ident :db/valueType :db/cardinality :db/unique :db/index
   :db/doc :db/isComponent :db/noHistory :db/tupleAttrs
   :db/tupleType :db/tupleTypes])

(defn- extract-schema [db]
  (->> (:schema db)
       (keep (fn [[k v]]
               (when (and (keyword? k)
                          (not (system-attr? k))
                          (map? v)
                          (:db/valueType v))
                 (-> v
                     (select-keys schema-keys)
                     (assoc :db/ident k)))))
       (sort-by :db/ident)
       vec))

(defn- with-source-conn [src f]
  (cond
    (or (string? src) (instance? java.io.File src))
    (let [cfg (derive-db-config (str src))
          conn (d/connect cfg)]
      (try
        (f conn)
        (finally
          (d/release conn)
          (k-jdbc/release-pool! (:store cfg) :force? true))))

    (map? src)
    (let [conn (d/connect src)]
      (try
        (f conn)
        (finally
          (d/release conn)
          (when (= "sqlite" (get-in src [:store :dbtype]))
            (k-jdbc/release-pool! (:store src) :force? true)))))

    :else
    (f src)))

(defn- with-target-conn [target f]
  (if (map? target)
    (do
      (when-let [dbname (get-in target [:store :dbname])]
        (io/make-parents dbname))
      (when-not (d/database-exists? target)
        (d/create-database target))
      (let [conn (d/connect target)]
        (try
          (f conn)
          (finally
            (d/release conn)
            (when (= "sqlite" (get-in target [:store :dbtype]))
              (k-jdbc/release-pool! (:store target) :force? true))))))
    (f target)))

(defn- export-history! [db]
  (let [all-datoms (d/datoms (d/history db) :eavt)
        tx-instants (reduce
                     (fn [acc datom]
                       (if (= :db/txInstant (resolve-attr db (:a datom)))
                         (assoc acc (:tx datom) (:v datom))
                         acc))
                     {}
                     all-datoms)
        user-datoms (filter
                     (fn [datom]
                       (let [a (resolve-attr db (:a datom))]
                         (and a (not (system-attr? a)))))
                     all-datoms)
        by-tx (group-by :tx user-datoms)]
    (doseq [[tx datoms] (sort-by key by-tx)]
      (prn {:type :tx
            :tx tx
            :tx-instant (get tx-instants tx)
            :datoms (mapv (fn [datom]
                            [(if (:added datom) :db/add :db/retract)
                             (:e datom)
                             (resolve-attr db (:a datom))
                             (:v datom)])
                          datoms)}))))

(defn- export-current! [db]
  (let [user-datoms (filter
                     (fn [datom]
                       (let [a (resolve-attr db (:a datom))]
                         (and a (not (system-attr? a)))))
                     (d/datoms db :eavt))]
    (doseq [ds (partition-by :e user-datoms)]
      (prn {:type :entity
            :e (:e (first ds))
            :datoms (mapv (fn [datom]
                            [(resolve-attr db (:a datom))
                             (:v datom)])
                          ds)}))))

(defn export-db!
  "Exports schema and data from a Datahike DB (SQLite path or connection)
  to a gzipped line-delimited EDN file.
  Options: :history? (default false)."
  ([src out-file]
   (export-db! src out-file {}))
  ([src out-file opts]
   (io/make-parents out-file)
   (with-source-conn src
     (fn [conn]
       (let [db (d/db conn)]
         (with-open [out (-> out-file
                             io/output-stream
                             GZIPOutputStream.
                             io/writer)]
           (binding [*out* out
                     *print-length* nil
                     *print-level* nil]
             (prn {:type :schema :schema (extract-schema db)})
             (if (:history? opts)
               (export-history! db)
               (export-current! db)))))))))

(defn- remap-eid [eid-map e]
  (get eid-map e (- e)))

(defn- update-eid-map [eid-map tempids]
  (reduce
   (fn [acc [k v]]
     (if (and (number? k) (neg? k))
       (assoc acc (- k) v)
       acc))
   eid-map
   tempids))

(defn- import-schema! [conn schema]
  (let [existing (set (keys (:schema (d/db conn))))
        missing (remove (fn [attr] (contains? existing (:db/ident attr)))
                        schema)]
    (when (seq missing)
      (d/transact conn (vec missing)))))

(defn- transact-entities! [conn eid-map ref-attrs entities]
  (let [ops (vec
             (for [{:keys [e datoms]} entities
                   [a v] datoms]
               [:db/add
                (remap-eid eid-map e)
                a
                (if (contains? ref-attrs a)
                  (remap-eid eid-map v)
                  v)]))
        report (d/transact conn ops)]
    (update-eid-map eid-map (:tempids report))))

(defn- transact-tx-record! [conn eid-map ref-attrs {:keys [datoms]}]
  (let [ops (vec
             (for [[op e a v] datoms]
               [op
                (remap-eid eid-map e)
                a
                (if (contains? ref-attrs a)
                  (remap-eid eid-map v)
                  v)]))
        report (d/transact conn ops)]
    (update-eid-map eid-map (:tempids report))))

(defn import-db!
  "Imports schema and data from a gzipped line-delimited EDN export file
  into a target Datahike DB (config map or connection).
  Options: :batch-size (default 1000), :include-schema? (default true)."
  ([target in-file]
   (import-db! target in-file {}))
  ([target in-file opts]
   (let [batch-size (or (:batch-size opts) 1000)
         include-schema? (if (contains? opts :include-schema?)
                           (:include-schema? opts)
                           true)]
     (with-target-conn target
       (fn [conn]
         (with-open [in (-> in-file
                            io/input-stream
                            GZIPInputStream.
                            io/reader)]
           (let [records (map edn/read-string (line-seq in))
                 first-rec (first records)
                 schema (when (= :schema (:type first-rec))
                          (:schema first-rec))
                 ref-attrs (set (keep (fn [attr]
                                        (when (= :db.type/ref
                                                 (:db/valueType attr))
                                          (:db/ident attr)))
                                      schema))
                 data-recs (if schema (rest records) records)]
             (when (and include-schema? (seq schema))
               (import-schema! conn schema))
             (loop [eid-map {}
                    pending []
                    recs data-recs]
               (if-let [rec (first recs)]
                 (case (:type rec)
                   :entity
                   (let [next-pending (conj pending rec)]
                     (if (>= (count next-pending) batch-size)
                       (recur (transact-entities!
                               conn eid-map ref-attrs next-pending)
                              []
                              (rest recs))
                       (recur eid-map next-pending (rest recs))))
                   :tx
                   (let [eid-map (if (seq pending)
                                   (transact-entities!
                                    conn eid-map ref-attrs pending)
                                   eid-map)]
                     (recur (transact-tx-record!
                             conn eid-map ref-attrs rec)
                            []
                            (rest recs)))
                   (recur eid-map pending (rest recs)))
                 (when (seq pending)
                   (transact-entities!
                    conn eid-map ref-attrs pending)))))))))))

(defn write-config!
  "Writes a Datahike config map as pretty-printed EDN to out-file."
  [config out-file]
  (io/make-parents out-file)
  (with-open [w (io/writer out-file)]
    (binding [*out* w]
      (pprint/pprint config))))

(defn read-config
  "Reads a Datahike config map from an EDN file."
  [in-file]
  (edn/read-string (slurp in-file)))

(defn extract-config!
  "Derives the Datahike config from a SQLite DB and writes it to out-file."
  ([dbname out-file]
   (extract-config! dbname out-file {}))
  ([dbname out-file opts]
   (let [cfg (derive-db-config dbname opts)]
     (write-config! cfg out-file)
     cfg)))

(defn vacuum!
  "Vacuums and checkpoints a SQLite database if present."
  [config]
  (when (= "sqlite" (get-in config [:store :dbtype]))
    (when-let [dbname (get-in config [:store :dbname])]
      (when (.exists (io/file dbname))
        (with-open [conn (java.sql.DriverManager/getConnection
                          (str "jdbc:sqlite:" dbname))
                    stmt (.createStatement conn)]
          (.execute stmt "VACUUM;")
          (.execute stmt "PRAGMA wal_checkpoint(TRUNCATE);"))))))

(defn gc!
  "Runs Datahike storage garbage collection and (for SQLite) vacuums."
  ([target]
   (gc! target {}))
  ([target opts]
   (let [cfg (cond
               (or (string? target) (instance? java.io.File target))
               (derive-db-config (str target))
               (map? target) target
               :else nil)]
     (with-source-conn (or cfg target)
       (fn [conn]
         (when (not= :memory (get-in (d/db conn) [:config :store :backend]))
           @(d/gc-storage conn (java.util.Date.)))))
     (when (and cfg (not (false? (:vacuum? opts))))
       (vacuum! cfg)))))

(defn usage []
  (str/join
   "\n"
   ["Usage: clojure -M -m datahike-migration.core <command> [args] [options]"
    ""
    "Commands:"
    "  extract-config <sqlite-db> <config.edn> [--table <name>] [--branch <kw>]"
    "  export <config.edn> <export.edn.gz> [--history]"
    "  import <config.edn> <export.edn.gz> [--batch-size <n>] [--no-schema]"
    "  gc <config.edn> [--no-vacuum]"]))

(defn- parse-flags [flags]
  (loop [opts {}
         [flag & more] flags]
    (if-not flag
      opts
      (case flag
        "--history" (recur (assoc opts :history? true) more)
        "--no-schema" (recur (assoc opts :include-schema? false) more)
        "--no-vacuum" (recur (assoc opts :vacuum? false) more)
        "--table" (recur (assoc opts :table (first more)) (rest more))
        "--branch" (let [b (first more)]
                     (recur (assoc opts :branch
                                   (keyword (str/replace b #"^:" "")))
                            (rest more)))
        "--batch-size" (recur (assoc opts :batch-size
                                     (parse-long (first more)))
                              (rest more))
        (throw (ex-info (str "Unknown option: " flag) {:flag flag}))))))

(defn run-cli!
  "Executes a migration CLI command."
  [[cmd & args]]
  (case cmd
    "extract-config"
    (let [[dbname out-file & flags] args]
      (if (and dbname out-file)
        (extract-config! dbname out-file (parse-flags flags))
        (println (usage))))

    "export"
    (let [[cfg-file out-file & flags] args]
      (if (and cfg-file out-file)
        (export-db! (read-config cfg-file) out-file (parse-flags flags))
        (println (usage))))

    "import"
    (let [[cfg-file in-file & flags] args]
      (if (and cfg-file in-file)
        (import-db! (read-config cfg-file) in-file (parse-flags flags))
        (println (usage))))

    "gc"
    (let [[cfg-file & flags] args]
      (if cfg-file
        (gc! (read-config cfg-file) (parse-flags flags))
        (println (usage))))

    (println (usage))))

(defn -main [& args]
  (try
    (run-cli! args)
    (finally
      (shutdown-agents))))
