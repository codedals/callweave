(defproject callweave "0.1.0-SNAPSHOT"
  :description "Telnyx-powered AI assistant with call forwarding capabilities"
  :url "https://github.com/codedals/callweave"
  :license {:name "EPL-2.0 OR GPL-2.0-or-later WITH Classpath-exception-2.0"
            :url "https://www.eclipse.org/legal/epl-2.0/"}
  :dependencies [[org.clojure/clojure "1.11.1"]
                 [org.clojure/core.async "1.8.730"] ;; For async processing
                 [org.clojure/tools.logging "1.2.4"] ;; Logging abstraction
                 [ch.qos.logback/logback-classic "1.4.11"] ;; Logging implementation
                 [ring "1.9.6"]
                 [ring/ring-defaults "0.3.4"]
                 [ring/ring-json "0.5.1"]
                 [compojure "1.7.0"]
                 [http-kit "2.6.0"]
                 [cheshire "5.11.0"]
                 [environ "1.2.0"]
                 [clj-http "3.12.3"]
                 [org.clj-commons/clj-http-lite "1.0.13"]  ;; For streaming responses
                 [babashka/fs "0.3.17"] ;; File system utilities
                 [buddy/buddy-sign "3.4.333"] ;; For JWT signing
                 [buddy/buddy-core "1.10.413"] ;; Cryptographic functions
                 [javax.xml.bind/jaxb-api "2.3.1"] ;; Required for Base64 on JDK 9+
                 [org.clojure/data.codec "0.1.1"] ;; For Base64 encoding/decoding
                 ]
  :main ^:skip-aot telephony-ai-assistant.core
  :target-path "target/%s"
  :profiles {:uberjar {:aot :all
                       :jvm-opts ["-Dclojure.compiler.direct-linking=true"]}
             :dev {:dependencies [[javax.servlet/servlet-api "2.5"]]}}
  :plugins [[lein-environ "1.2.0"]])
