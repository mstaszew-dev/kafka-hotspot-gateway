module ApRelay.Producer (Caps, newCaps, Queues, newQueues, bulkCapFor, readerStep, nextPrio, nextBulk, pumpOne) where

import ApRelay.Bucket (Bucket, newBucket, spendTokens, takeTokens)
import ApRelay.Frame (buildFrame, classify)
import ApRelay.Topics (Direction, Proto (..), protoName, topicName)
import Control.Concurrent.STM (STM, atomically)
import Control.Concurrent.STM.TChan (TChan, newTChan, readTChan, writeTChan)
import Control.Concurrent.STM.TVar (TVar, modifyTVar', newTVar, readTVar, writeTVar)
import qualified Data.ByteString as BS
import qualified Data.ByteString.Char8 as BSC
import Data.IORef (IORef, atomicModifyIORef')
import qualified Data.Map as Map

data Caps = Caps
  { mainCap :: Bucket,
    prioCap :: Bucket
  }

newCaps :: Double -> Double -> Caps
newCaps rate now = Caps (newBucket rate (max 1500 (rate * 0.375)) now) (newBucket rate 1500 now)

admit :: Bool -> Double -> Int -> Caps -> (Caps, Double)
admit True now n caps =
  let (bucket, wait) = takeTokens (prioCap caps) now n
      shared = spendTokens (mainCap caps) now n
   in (Caps shared bucket, wait)
admit False now n caps =
  let (bucket, wait) = takeTokens (mainCap caps) now n
   in (caps {mainCap = bucket}, wait)

data Queued = Queued
  { qProto :: Proto,
    qPkt :: BS.ByteString
  }

data BQueue a = BQueue
  { bqChan :: TChan a,
    bqLen :: TVar Int,
    bqCap :: Int
  }

newBQueue :: Int -> STM (BQueue a)
newBQueue cap = BQueue <$> newTChan <*> newTVar 0 <*> pure cap

tryWriteBQueue :: BQueue a -> a -> STM Bool
tryWriteBQueue q x = do
  n <- readTVar (bqLen q)
  if n >= bqCap q
    then pure False
    else do
      writeTChan (bqChan q) x
      writeTVar (bqLen q) (n + 1)
      pure True

readBQueue :: BQueue a -> STM a
readBQueue q = do
  x <- readTChan (bqChan q)
  modifyTVar' (bqLen q) (subtract 1)
  pure x

data Queues = Queues
  { prioQ :: BQueue Queued,
    bulkQ :: BQueue Queued
  }

bulkCapFor :: Double -> Int
bulkCapFor rate = max 1 (min 4 (round (rate / 16000)))

newQueues :: Int -> IO Queues
newQueues bulkCap = atomically (Queues <$> newBQueue 128 <*> newBQueue bulkCap)

isPrio :: Queued -> Bool
isPrio q = case qProto q of
  Icmp -> True
  _ -> BS.length (qPkt q) <= 200

readerStep :: Queues -> IO BS.ByteString -> IO (Int, Bool)
readerStep qs readPkt = do
  pkt <- readPkt
  let q = Queued (classify pkt) pkt
      chan = if isPrio q then prioQ qs else bulkQ qs
  enqueued <- atomically (tryWriteBQueue chan q)
  pure (BS.length pkt, enqueued)

nextPrio :: Queues -> IO Queued
nextPrio = atomically . readBQueue . prioQ

nextBulk :: Queues -> IO Queued
nextBulk = atomically . readBQueue . bulkQ

pumpOne ::
  IO Queued ->
  IO Double ->
  (Double -> IO ()) ->
  (Bool -> String -> BS.ByteString -> BS.ByteString -> Int -> IO ()) ->
  Direction ->
  Int ->
  IORef (Map.Map String Int) ->
  IORef Caps ->
  IO ()
pumpOne nextPkt clock pace send dir octet seqs caps = do
  q <- nextPkt
  now <- clock
  let proto = qProto q
      pkt = qPkt q
      topic = topicName octet dir proto
  wait <- atomicModifyIORef' caps (admit (isPrio q) now (BS.length pkt))
  pace wait
  seqNum <- atomicModifyIORef' seqs $ \m ->
    let n = Map.findWithDefault 0 topic m
     in (Map.insert topic (n + 1) m, n)
  send (isPrio q) topic (BSC.pack (flowKey pkt proto)) (buildFrame pkt) seqNum

flowKey :: BS.ByteString -> Proto -> String
flowKey pkt proto
  | BS.length pkt >= 20 && ipv4 = dotted 12 ++ ">" ++ dotted 16 ++ ":" ++ protoName proto
  | otherwise = "other:" ++ protoName proto
  where
    ipv4 = case BS.uncons pkt of
      Just (b, _) -> b >= 0x40 && b < 0x50
      Nothing -> False
    dotted off = show (byteAt off) ++ "." ++ show (byteAt (off + 1)) ++ "." ++ show (byteAt (off + 2)) ++ "." ++ show (byteAt (off + 3))
    byteAt i = BS.index pkt i
