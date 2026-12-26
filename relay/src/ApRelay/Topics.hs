{-# LANGUAGE OverloadedStrings #-}

module ApRelay.Topics
  ( Direction (..),
    Proto (..),
    allProtos,
    protoName,
    clientName,
    topicName,
    parseOctet,
    clientTopics,
    clientPrefix,
    brokerProps,
    newTopicFor,
    createClientTopics,
    removeClientTopics,
    listTopics,
    isAlreadyExists,
  )
where

import Control.Monad (forM)
import Data.List (isInfixOf, isPrefixOf)
import Data.Map (Map, fromList)
import Data.Text (pack, unpack)
import Kafka.Metadata (KafkaMetadata (..), TopicMetadata (..), allTopicsMetadata)
import Kafka.Producer (BrokerAddress (..), KafkaProducer, ProducerProperties, brokersList, extraProp)
import Kafka.Topic (NewTopic (NewTopic), PartitionCount (..), ReplicationFactor (..), TopicName (..), createTopic, deleteTopic)
import Kafka.Types (KafkaError, Timeout (..))

data Direction = Up | Down
  deriving stock (Show, Eq)

data Proto = Icmp | Udp | Tcp | Igmp | Gre | Esp | Ah | Sctp | Other
  deriving stock (Show, Eq, Enum, Bounded)

allProtos :: [Proto]
allProtos = [minBound .. maxBound]

protoName :: Proto -> String
protoName Tcp = "tcp"
protoName Udp = "udp"
protoName Icmp = "icmp"
protoName Igmp = "igmp"
protoName Gre = "gre"
protoName Esp = "esp"
protoName Ah = "ah"
protoName Sctp = "sctp"
protoName Other = "other"

dirName :: Direction -> String
dirName Up = "up"
dirName Down = "down"

clientName :: Int -> Direction -> String
clientName octet dir = "client" ++ show octet ++ "-" ++ dirName dir

topicName :: Int -> Direction -> Proto -> String
topicName octet dir proto =
  clientPrefix octet ++ dirName dir ++ "_" ++ protoName proto

parseOctet :: String -> Either String Int
parseOctet s = case reads s of
  [(n, "")] | n >= 2 && n <= 254 -> Right n
  _ -> Left ("bad octet (need 2..254): " ++ s)

clientPrefix :: Int -> String
clientPrefix octet = "client" ++ show octet ++ "_"

clientTopics :: Int -> [String]
clientTopics octet = [topicName octet d p | d <- [Up, Down], p <- allProtos]

brokerProps :: ProducerProperties
brokerProps =
  brokersList [BrokerAddress (pack "127.0.0.1:9092")]
    <> extraProp "socket.timeout.ms" "10000"

topicCfg :: Map String String
topicCfg = fromList [("retention.ms", "120000"), ("retention.bytes", "10485760")]

newTopicFor :: String -> NewTopic
newTopicFor name =
  NewTopic (TopicName (pack name)) (PartitionCount 1) (ReplicationFactor 1) topicCfg

isAlreadyExists :: KafkaError -> Bool
isAlreadyExists err = "AlreadyExists" `isInfixOf` show err

createClientTopics :: KafkaProducer -> Int -> IO [Either KafkaError String]
createClientTopics kp octet = forM (clientTopics octet) $ \name ->
  fmap (const name) <$> createTopic kp (newTopicFor name)

removeClientTopics :: KafkaProducer -> Int -> IO (Either KafkaError [String])
removeClientTopics kp octet = do
  names <- listTopics kp
  case names of
    Left err -> pure (Left err)
    Right every -> do
      let mine = filter (clientPrefix octet `isPrefixOf`) every
      results <- forM mine $ \name -> deleteTopic kp (TopicName (pack name))
      case [e | Left e <- results] of
        (e : _) -> pure (Left e)
        [] -> pure (Right mine)

listTopics :: KafkaProducer -> IO (Either KafkaError [String])
listTopics kp = do
  res <- allTopicsMetadata kp (Timeout 10000)
  pure $ fmap (\md -> [unpack (tnName (tmTopicName t)) | t <- kmTopics md]) res
  where
    tnName (TopicName t) = t
