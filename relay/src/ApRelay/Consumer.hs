module ApRelay.Consumer (consumerBucket, handleBatch, oldestAge) where

import ApRelay.Bucket (Bucket, newBucket)
import ApRelay.Frame (parseFrame)
import ApRelay.Guard (Marks, advance, isNew)
import ApRelay.Stats (Stats, countPacket, countRepeat)
import qualified Data.ByteString as BS
import Data.IORef (IORef, modifyIORef', readIORef)
import Control.Monad (when)
import Data.Int (Int64)
import Data.List (isSuffixOf, sortOn)

maxAgeMs :: Int64
maxAgeMs = 1000

consumerBucket :: Double -> Double -> Bucket
consumerBucket rate now = newBucket (rate * 1.25) 1500 now

oldestAge :: Int64 -> [(String, Int64, Int64, BS.ByteString)] -> Int64
oldestAge nowMs records = maximum (0 : [nowMs - ts | (_, _, ts, _) <- records])

handleBatch ::
  IO Int64 ->
  IORef Marks ->
  IORef Stats ->
  (Marks -> IO ()) ->
  [(String, Int64, Int64, BS.ByteString)] ->
  (BS.ByteString -> IO ()) ->
  IO Int
handleBatch clock marksRef statsRef save records writePkt = do
  before <- readIORef marksRef
  written <- go (sortOn prioKey records) 0
  after <- readIORef marksRef
  when (after /= before) $ save after
  pure written
  where
    prioKey (topic, _, _, _) = if "_icmp" `isSuffixOf` topic then 0 :: Int else 1
    go [] n = pure n
    go ((topic, off, ts, frame) : rest) n = do
      marks <- readIORef marksRef
      if not (isNew marks topic off ts)
        then do
          modifyIORef' statsRef (countRepeat topic)
          go rest n
        else do
          nowMs <- clock
          wrote <- case parseFrame frame of
            Right (_, pkt) | nowMs - ts <= maxAgeMs -> do
              writePkt pkt
              doneMs <- clock
              modifyIORef' statsRef (countPacket topic (BS.length pkt) (fromIntegral (doneMs - ts)))
              pure 1
            _ -> pure 0
          modifyIORef' marksRef (advance topic off ts)
          go rest (n + wrote)
