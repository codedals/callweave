(ns telephony-ai-assistant.streaming
  (:require [clojure.core.async :as async :refer [>! <! go go-loop chan close! timeout put!]]
            [clj-http.lite.client :as client-lite]
            [cheshire.core :as json]
            [clojure.string :as str]
            [babashka.fs :as fs]
            [environ.core :refer [env]]
            [clojure.java.io :as io])
  (:import [java.util.concurrent Executors]
           [java.util UUID]
           [java.io InputStream File]))

;; Configuration
(def temp-dir (or (env :temp-audio-dir) "temp-audio"))
; tokens per chunk for processing
(def stream-chunk-size 20)

;; Ensure temp directory exists
(defn ensure-temp-dir []
  (when-not (fs/exists? temp-dir)
    (fs/create-dir temp-dir)))

;; Buffer for accumulating partial sentences
(defn create-text-buffer []
  (atom {:complete-sentences []
         :current-fragment ""
         :finished? false}))

;; Sentence chunking logic
(defn add-text-to-buffer [buffer text]
  (swap! buffer
         (fn [{:keys [complete-sentences current-fragment] :as state}]
           (let [combined (str current-fragment text)
                 ;; Split by sentence boundaries, keeping delimiters
                 parts (str/split combined #"(?<=[.!?;]) (?=\p{Upper})")
                 ;; Check if the text ends with a sentence delimiter
                 ends-with-delimiter? (boolean (re-find #"[.!?;]$" combined))
                 ;; If it ends with a delimiter, all parts are complete sentences
                 [complete-parts, new-fragment] (if ends-with-delimiter?
                                                 [parts ""]
                                                 [(butlast parts) (last parts)])
                 ;; Handle case where there's only one part and it's not complete
                 [complete-parts, new-fragment] (if (and (= (count parts) 1)
                                                         (not ends-with-delimiter?))
                                                 [[] combined]
                                                 [complete-parts new-fragment])]
             {:complete-sentences (into complete-sentences complete-parts)
              :current-fragment (or new-fragment "")
              :finished? (:finished? state)}))))

;; Mark the buffer as finished (no more incoming tokens)
(defn finalize-buffer [buffer]
  (swap! buffer
         (fn [{:keys [complete-sentences current-fragment] :as state}]
           (if (str/blank? current-fragment)
             (assoc state :finished? true)
             {:complete-sentences (conj complete-sentences current-fragment)
              :current-fragment ""
              :finished? true}))))

;; Get any complete sentences from the buffer
(defn get-complete-sentences [buffer]
  (let [{:keys [complete-sentences]} @buffer]
    (when (seq complete-sentences)
      (let [sentences (vec complete-sentences)]
        (swap! buffer assoc :complete-sentences [])
        sentences))))

;; OpenAI streaming handler
(defn stream-openai-response [transcript callback]
  (let [buffer (create-text-buffer)
        request-body {:model (or (env :ai-model) "gpt-4")
                      :messages [{:role "system"
                                  :content (str "You are an AI assistant answering a phone call. "
                                                "Your responses should be concise, conversational, and designed to be read aloud. "
                                                "Keep responses under 50 words when possible.")}
                                 {:role "user"
                                  :content transcript}]
                      :stream true
                      :max_tokens 200
                      :temperature 0.7}]

    (go
      (try
        (client-lite/post "https://api.openai.com/v1/chat/completions"
                          {:headers {"Content-Type" "application/json"
                                     "Authorization" (str "Bearer " (env :ai-api-key))}
                           :body (json/generate-string request-body)
                           :as :stream
                           :stream-callback (fn [^InputStream stream]
                                              (with-open [reader (io/reader stream)]
                                                (loop [line (.readLine reader)]
                                                  (when line
                                                    (when (str/starts-with? line "data: ")
                                                      (let [data-str (subs line 6)
                                                            data (if (= data-str "[DONE]")
                                                                   {:done true}
                                                                   (try
                                                                     (json/parse-string data-str true)
                                                                     (catch Exception _ nil)))]
                                                        (when-let [content (get-in data [:choices 0 :delta :content])]
                                                          (add-text-to-buffer buffer content)

                                                          ;; Check if we have complete sentences to process
                                                          (when-let [sentences (get-complete-sentences buffer)]
                                                            (callback sentences)))))

                                                    (recur (.readLine reader))))))})

        ;; Finalize and send any remaining text
      (finalize-buffer buffer)
      (when-let [final-sentences (get-complete-sentences buffer)]
        (callback final-sentences))

      (callback [:complete])

      (catch Exception e
        (println "Error in OpenAI streaming:" (.getMessage e))
        (callback [(str "I apologize, but I'm having trouble processing your request right now. "
                        "Please try again or ask to speak with a human.")]))))

  ;; Return the buffer for monitoring
  buffer))

;; Anthropic streaming handler
(defn stream-anthropic-response [transcript callback]
  (let [buffer (create-text-buffer)
        request-body {:model (or (env :ai-model) "claude-3-opus-20240229")
                      :messages [{:role "user"
                                  :content transcript}]
                      :system "You are an AI assistant answering a phone call. Your responses should be concise, conversational, and designed to be read aloud. Keep responses under 50 words when possible."
                      :stream true
                      :max_tokens 200}]

    (go
      (try
        (client-lite/post "https://api.anthropic.com/v1/messages"
                         {:headers {"Content-Type" "application/json"
                                   "anthropic-version" "2023-06-01"
                                   "x-api-key" (env :ai-api-key)}
                          :body (json/generate-string request-body)
                          :as :stream
                          :stream-callback (fn [^InputStream stream]
                                            (with-open [reader (io/reader stream)]
                                              (loop [line (.readLine reader)]
                                                (when line
                                                  (when (str/starts-with? line "data: ")
                                                    (let [data-str (subs line 6)
                                                          data (try
                                                                 (json/parse-string data-str true)
                                                                 (catch Exception _ nil))]
                                                      (when (= (:type data) "content_block_delta")
                                                        (when-let [content (:text (:delta data))]
                                                          (add-text-to-buffer buffer content)

                                                          ;; Check if we have complete sentences to process
                                                          (when-let [sentences (get-complete-sentences buffer)]
                                                            (callback sentences))))))

                                                  (recur (.readLine reader))))))})

        ;; Finalize and send any remaining text
        (finalize-buffer buffer)
        (when-let [final-sentences (get-complete-sentences buffer)]
          (callback final-sentences))

        (callback [:complete])

        (catch Exception e
          (println "Error in Anthropic streaming:" (.getMessage e))
          (callback [(str "I apologize, but I'm having trouble processing your request right now. "
                         "Please try again or ask to speak with a human.")]))))

    ;; Return the buffer for monitoring
    buffer))

;; Generic streaming response function
(defn stream-ai-response [transcript callback]
  (let [ai-provider (or (env :ai-provider) "openai")]
    (case ai-provider
      "openai" (stream-openai-response transcript callback)
      "anthropic" (stream-anthropic-response transcript callback)
      (do
        (println "Unsupported AI provider:" ai-provider)
        (callback ["I apologize, but there seems to be a configuration issue. Please try again later."])
        nil))))

;; Store for streaming responses
(def streaming-responses (atom {}))

;; Functions to manage streaming responses
(defn create-streaming-response [call-leg-id]
  (let [response-id (str (UUID/randomUUID))
        chunks-channel (chan 100)]
    (swap! streaming-responses assoc response-id
           {:call-leg-id call-leg-id
            :chunks-channel chunks-channel
            :current-index 0
            :chunks []
            :complete? false})
    response-id))

(defn add-response-chunk [response-id chunk]
  (swap! streaming-responses update-in [response-id :chunks] conj chunk)
  (when-let [chunks-channel (get-in @streaming-responses [response-id :chunks-channel])]
    (async/put! chunks-channel :new-chunk)))

(defn add-response-chunks [response-id chunks]
  (doseq [chunk chunks]
    (add-response-chunk response-id chunk)))

(defn mark-streaming-response-complete [response-id]
  (swap! streaming-responses assoc-in [response-id :complete?] true)
  (when-let [chunks-channel (get-in @streaming-responses [response-id :chunks-channel])]
    (async/put! chunks-channel :complete)))

(defn get-next-chunk [response-id]
  (let [response-data (get @streaming-responses response-id)
        current-index (:current-index response-data)
        chunks (:chunks response-data)]
    (when (< current-index (count chunks))
      (let [chunk (nth chunks current-index)]
        (swap! streaming-responses update-in [response-id :current-index] inc)
        chunk))))

(defn has-more-chunks? [response-id]
  (let [response-data (get @streaming-responses response-id)
        current-index (:current-index response-data)
        chunks (:chunks response-data)
        complete? (:complete? response-data)]
    (or (< current-index (count chunks))
        (not complete?))))

;; Clean up completed responses after some time
(defn schedule-cleanup [response-id]
  (let [^java.util.concurrent.ScheduledExecutorService executor (Executors/newSingleThreadScheduledExecutor)]
    (.schedule executor
               ^java.util.concurrent.Callable (fn []
                 (swap! streaming-responses dissoc response-id)
                 nil)
               30
               java.util.concurrent.TimeUnit/MINUTES)))

;; Removed init function to prevent unbound fn error
