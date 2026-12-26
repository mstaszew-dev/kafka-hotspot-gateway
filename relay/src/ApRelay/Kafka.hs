{-# LANGUAGE OverloadedStrings #-}

module ApRelay.Kafka
  ( newProducer,
    newConsumerK,
    produceDrop,
    pollBatch,
    drainBatch,
    commit,
    closeProducerK,
    closeConsumerK,
  )
where

import Control.Concurrent (threadDelay)
import Control.Exception (ErrorCall (..), throwIO)
import Control.Monad (void)
import qualified Data.ByteString as BS
import qualified Data.ByteString.Char8 as BSC
import Data.Int (Int64)
import Data.List (isInfixOf)
import Data.Map (fromList)
import Data.Text (pack, unpack)
import qualified Kafka.Consumer as C
import Kafka.Consumer (ConsumerGroupId (..), KafkaConsumer)
import qualified Kafka.Producer as P
import Kafka.Producer (KafkaProducer)
import Kafka.Topic (TopicName (..))
import Kafka.Types (BrokerAddress (..), KafkaError (..), Millis (..), Timeout (..), headersFromList)

broker :: BrokerAddress
broker = BrokerAddress (pack "127.0.0.1:9092")

newProducer :: String -> Int -> IO KafkaProducer
newProducer clientId maxBuffered = do
  res <- P.newProducer props
  either (throwIO . ErrorCall . show) pure res
  where
    props =
      P.brokersList [broker]
        <> P.extraProps
          ( fromList
              [ ("client.id", pack clientId),
                ("acks", "all"),
                ("enable.idempotence", "true"),
                ("linger.ms", "10"),
                ("max.in.flight.requests.per.connection", "5"),
                ("socket.timeout.ms", "10000"),
                ("queue.buffering.max.messages", pack (show maxBuffered)),
                ("queue.buffering.max.kbytes", "1024")
              ]
          )

newConsumerK :: String -> [String] -> Bool -> IO KafkaConsumer
newConsumerK group topics earliest = do
  res <- C.newConsumer props sub
  either (throwIO . ErrorCall . show) pure res
  where
    props =
      C.brokersList [broker]
        <> C.groupId (ConsumerGroupId (pack group))
        <> C.noAutoCommit
        <> C.callbackPollMode C.CallbackPollModeSync
        <> C.extraProps (fromList [("group.instance.id", pack group), ("client.id", pack group)])
    sub = C.topics (map (TopicName . pack) topics) <> C.offsetReset (if earliest then C.Earliest else C.Latest)

produceDrop :: KafkaProducer -> String -> BS.ByteString -> BS.ByteString -> Int -> IO Bool
produceDrop kp topic key val seqNum = go (50 :: Int)
  where
    rec =
      P.ProducerRecord
        (TopicName (pack topic))
        P.UnassignedPartition
        (Just key)
        (Just val)
        (headersFromList [(BSC.pack "seq", BSC.pack (show seqNum))])
    go 0 = throwIO (ErrorCall ("produce failed after retry: " ++ topic))
    go n = do
      err <- P.produceMessage kp rec
      case err of
        Nothing -> pure True
        Just e
          | "QueueFull" `isInfixOf` show e -> pure False
          | otherwise -> threadDelay 100000 >> go (n - 1)

drainBatch :: (Monad m) => (Int -> m (Maybe a)) -> Int -> m [a]
drainBatch poll maxN = poll 100 >>= maybe (pure []) (\x -> go 1 [x])
  where
    go n acc
      | n >= maxN = pure (reverse acc)
      | otherwise = poll 0 >>= maybe (pure (reverse acc)) (\x -> go (n + 1) (x : acc))

pollBatch :: KafkaConsumer -> Int -> IO [(String, Int64, Int64, BS.ByteString)]
pollBatch kc = drainBatch pollOne
  where
    pollOne ms = either (const Nothing) decode <$> C.pollMessage kc (Timeout ms)
    decode rec
      | Just v <- C.crValue rec,
        let TopicName t = C.crTopic rec
            C.Offset off = C.crOffset rec =
          Just (unpack t, off, millis (C.crTimestamp rec), v)
      | otherwise = Nothing
    millis (C.CreateTime (Millis ms)) = ms
    millis (C.LogAppendTime (Millis ms)) = ms
    millis C.NoTimestamp = 0

commit :: KafkaConsumer -> IO ()
commit kc = void (C.commitAllOffsets C.OffsetCommit kc)

closeProducerK :: KafkaProducer -> IO ()
closeProducerK = void . P.closeProducer

closeConsumerK :: KafkaConsumer -> IO ()
closeConsumerK kc = void (C.closeConsumer kc)
