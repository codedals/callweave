(ns telephony-ai-assistant.core-test
  (:require [clojure.test :refer :all]
            [telephony-ai-assistant.core :refer :all]))

(deftest sanity-test
  (testing "Basic application setup"
    (is (not (nil? app)))))

(deftest config-test
  (testing "Configuration values"
    (is (or (nil? secret-code) (string? secret-code)))))
