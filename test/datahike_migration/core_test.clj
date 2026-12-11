(ns datahike-migration.core-test
  (:require [clojure.test :as t]
            [datahike.api :as d]
            [datahike-migration.core :as migration]
            [konserve-jdbc.core :as k-jdbc]
            [test-with-files.tools :refer [with-tmp-dir]]))

(def test-schema
  [{:db/ident :test/name
    :db/valueType :db.type/string
    :db/cardinality :db.cardinality/one
    :db/unique :db.unique/identity}
   {:db/ident :test/val
    :db/valueType :db.type/string
    :db/cardinality :db.cardinality/one}
   {:db/ident :test/num
    :db/valueType :db.type/long
    :db/cardinality :db.cardinality/one}])

(defn- sqlite-config [path store-id]
  {:store {:backend :jdbc
           :dbtype "sqlite"
           :dbname path
           :id store-id}
   :schema-flexibility :write
   :attribute-refs? true
   :keep-history? false
   :commit-graph? false
   :fuse-index-roots? true
   :max-string-length 0
   :initial-tx test-schema})

(defn- release-sqlite! [conn cfg]
  (try
    (d/release conn)
    (finally
      (k-jdbc/release-pool! (:store cfg) :force? true))))

(defn- delete-sqlite! [path]
  (doseq [ext ["" "-wal" "-shm"]]
    (.delete (java.io.File. (str path ext)))))

(t/deftest derive-db-config-roundtrip
  (with-tmp-dir tmp-dir
    (let [path (str tmp-dir "/test.sqlite")
          store-id #uuid "11111111-2222-3333-4444-555555555555"
          cfg (sqlite-config path store-id)]
      (d/create-database cfg)
      (let [conn (d/connect cfg)]
        (try
          (d/transact conn [{:test/name "k1" :test/num 12345}])
          (finally
            (release-sqlite! conn cfg))))
      (let [derived (migration/derive-db-config path)]
        (t/is (= :jdbc (get-in derived [:store :backend])))
        (t/is (= "sqlite" (get-in derived [:store :dbtype])))
        (t/is (= path (get-in derived [:store :dbname])))
        (t/is (= store-id (get-in derived [:store :id])))
        (t/is (= :write (:schema-flexibility derived)))
        (t/is (true? (:attribute-refs? derived)))
        (t/is (false? (:keep-history? derived)))
        (t/is (false? (:commit-graph? derived)))
        (t/is (true? (:fuse-index-roots? derived)))
        (t/is (= 0 (:max-string-length derived)))
        (let [conn (d/connect derived)]
          (try
            (t/is (= 12345
                     (ffirst (d/q '[:find ?n
                                    :where
                                    [?e :test/name "k1"]
                                    [?e :test/num ?n]]
                                  (d/db conn)))))
            (d/transact conn [{:test/name "k1" :test/num 67890}])
            (t/is (= 67890
                     (ffirst (d/q '[:find ?n
                                    :where
                                    [?e :test/name "k1"]
                                    [?e :test/num ?n]]
                                  (d/db conn)))))
            (finally
              (release-sqlite! conn derived)
              (delete-sqlite! path))))))))

(t/deftest derive-db-config-missing-file
  (t/is (thrown? clojure.lang.ExceptionInfo
                 (migration/derive-db-config "/nonexistent/path.sqlite"))))

(t/deftest export-import-current-state
  (with-tmp-dir tmp-dir
    (let [src-path (str tmp-dir "/src.sqlite")
          target-path (str tmp-dir "/target.sqlite")
          export-file (str tmp-dir "/export.edn.gz")
          src-cfg (sqlite-config
                   src-path
                   #uuid "11111111-2222-3333-4444-555555555555")
          target-cfg {:store {:backend :jdbc
                              :dbtype "sqlite"
                              :dbname target-path
                              :id #uuid "22222222-3333-4444-5555-666666666666"}
                      :schema-flexibility :write
                      :attribute-refs? false
                      :keep-history? true}]
      (d/create-database src-cfg)
      (let [conn (d/connect src-cfg)]
        (try
          (d/transact conn [{:test/name "item" :test/num 54321 :test/val "v1"}])
          (finally
            (release-sqlite! conn src-cfg))))
      (migration/export-db! src-path export-file)
      (migration/import-db! target-cfg export-file)
      (let [conn (d/connect target-cfg)]
        (try
          (t/is (= #{[54321 "v1"]}
                   (d/q '[:find ?n ?v
                          :where
                          [?e :test/name "item"]
                          [?e :test/num ?n]
                          [?e :test/val ?v]]
                        (d/db conn))))
          (d/transact conn [{:test/name "item" :test/num 99999}])
          (t/is (= 99999
                   (ffirst (d/q '[:find ?n
                                  :where
                                  [?e :test/name "item"]
                                  [?e :test/num ?n]]
                                (d/db conn)))))
          (finally
            (release-sqlite! conn target-cfg)
            (delete-sqlite! src-path)
            (delete-sqlite! target-path)))))))

(t/deftest export-import-with-history
  (with-tmp-dir tmp-dir
    (let [export-file (str tmp-dir "/history.edn.gz")
          src-cfg {:store {:backend :memory
                           :id (java.util.UUID/randomUUID)}
                   :schema-flexibility :write
                   :attribute-refs? true
                   :keep-history? true
                   :initial-tx test-schema}
          target-cfg {:store {:backend :memory
                              :id (java.util.UUID/randomUUID)}
                      :schema-flexibility :write
                      :attribute-refs? false
                      :keep-history? true}]
      (d/create-database src-cfg)
      (d/create-database target-cfg)
      (let [src-conn (d/connect src-cfg)
            target-conn (d/connect target-cfg)]
        (try
          (d/transact src-conn [{:test/name "a" :test/val "v1"}])
          (d/transact src-conn [{:test/name "a" :test/val "v2"}])
          (migration/export-db! src-conn export-file {:history? true})
          (migration/import-db! target-conn export-file)
          (let [db (d/db target-conn)]
            (t/is (= "v2"
                     (ffirst (d/q '[:find ?v
                                    :where
                                    [?e :test/name "a"]
                                    [?e :test/val ?v]]
                                  db))))
            (t/is (= #{"v1" "v2"}
                     (set (map first
                               (d/q '[:find ?v
                                      :where
                                      [?e :test/name "a"]
                                      [?e :test/val ?v]]
                                    (d/history db)))))))
          (finally
            (d/release src-conn)
            (d/release target-conn)))))))

(t/deftest cli-full-migration-workflow
  (with-tmp-dir tmp-dir
    (let [src-path (str tmp-dir "/src.sqlite")
          target-path (str tmp-dir "/target.sqlite")
          src-cfg-file (str tmp-dir "/src-config.edn")
          target-cfg-file (str tmp-dir "/target-config.edn")
          export-file (str tmp-dir "/export.edn.gz")
          src-cfg (sqlite-config
                   src-path
                   #uuid "33333333-4444-5555-6666-777777777777")
          target-cfg {:store {:backend :jdbc
                              :dbtype "sqlite"
                              :dbname target-path
                              :id #uuid "44444444-5555-6666-7777-888888888888"}
                      :schema-flexibility :write
                      :attribute-refs? false
                      :keep-history? true}]
      (d/create-database src-cfg)
      (let [conn (d/connect src-cfg)]
        (try
          (d/transact conn [{:test/name "cli" :test/num 77777}])
          (finally
            (release-sqlite! conn src-cfg))))
      (migration/run-cli! ["extract-config" src-path src-cfg-file])
      (let [extracted (migration/read-config src-cfg-file)]
        (t/is (= src-path (get-in extracted [:store :dbname])))
        (t/is (= :write (:schema-flexibility extracted))))
      (migration/run-cli! ["export" src-cfg-file export-file])
      (t/is (.exists (java.io.File. export-file)))
      (migration/write-config! target-cfg target-cfg-file)
      (migration/run-cli! ["import" target-cfg-file export-file])
      (let [read-target (migration/read-config target-cfg-file)
            conn (d/connect read-target)]
        (try
          (t/is (= 77777
                   (ffirst (d/q '[:find ?n
                                  :where
                                  [?e :test/name "cli"]
                                  [?e :test/num ?n]]
                                (d/db conn)))))
          (finally
            (release-sqlite! conn read-target)
            (delete-sqlite! src-path)
            (delete-sqlite! target-path)))))))

(t/deftest cli-gc-command
  (with-tmp-dir tmp-dir
    (let [path (str tmp-dir "/gc.sqlite")
          cfg-file (str tmp-dir "/gc-config.edn")
          cfg (sqlite-config
               path
               #uuid "55555555-6666-7777-8888-999999999999")]
      (d/create-database cfg)
      (let [conn (d/connect cfg)]
        (try
          (d/transact conn [{:test/name "gc-item" :test/num 42}])
          (finally
            (release-sqlite! conn cfg))))
      (migration/write-config! (dissoc cfg :initial-tx) cfg-file)
      (migration/run-cli! ["gc" cfg-file])
      (let [read-cfg (migration/read-config cfg-file)
            conn (d/connect read-cfg)]
        (try
          (t/is (= 42
                   (ffirst (d/q '[:find ?n
                                  :where
                                  [?e :test/name "gc-item"]
                                  [?e :test/num ?n]]
                                (d/db conn)))))
          (finally
            (release-sqlite! conn read-cfg)
            (delete-sqlite! path)))))))
