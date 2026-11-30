(ns xtdb.compactor.reset-test
  (:require [clojure.test :as t]
            [xtdb.api :as xt]
            [xtdb.compactor :as c]
            [xtdb.compactor.reset :as cr]
            [xtdb.test-util :as tu]
            [xtdb.util :as util])
  (:import [xtdb.api Xtdb$Config]
           xtdb.api.log.Log
           xtdb.api.storage.Storage))

(t/deftest test-compactor-reset
  (util/with-tmp-dirs #{node-root}
    (with-open [node (tu/->local-node {:node-dir node-root, :compactor-threads 0})]
      (xt/execute-tx node [[:put-docs :foo {:xt/id 1, :name "foo"}]
                          [:put-docs :bar {:xt/id 1, :name "bar"}]])
      (tu/flush-block! node)
      (xt/execute-tx node [[:put-docs :bar {:xt/id 1, :name "baz"}]])
      (tu/flush-block! node))

    (cr/reset-compactor! (doto (Xtdb$Config.)
                           (.log (Log/localLog (.resolve node-root "log")))
                           (.storage (Storage/local (.resolve node-root "objects"))))
                         "xtdb"
                         {:dry-run? false})

    (with-open [node (tu/->local-node {:node-dir node-root, :compactor-threads 0})]
      (t/is (= [{:xt/id 1, :name "foo", :bar-name "baz"}]
               (xt/q node "SELECT f._id, f.name, b.name AS bar_name
                     FROM foo f
                     JOIN bar b ON f._id = b._id"))))

    (with-open [node (tu/->local-node {:node-dir node-root})]
      (c/compact-all! node #xt/duration "PT5M")
      (t/is (= [{:xt/id 1, :name "foo", :bar-name "baz"}]
               (xt/q node "SELECT f._id, f.name, b.name AS bar_name
                     FROM foo f
                     JOIN bar b ON f._id = b._id"))))))
