module ApRelay.Bucket (Bucket (..), newBucket, spendTokens, takeTokens) where

data Bucket = Bucket
  { bRate :: Double,
    bBurst :: Double,
    bTokens :: Double,
    bLast :: Double
  }
  deriving stock (Show, Eq)

newBucket :: Double -> Double -> Double -> Bucket
newBucket rate burst now = Bucket rate burst burst now

takeTokens :: Bucket -> Double -> Int -> (Bucket, Double)
takeTokens b0 now nbytes =
  let b = refill b0 now
      capped = bTokens b
      need = fromIntegral nbytes
      balance = capped - need
      sleep
        | balance >= 0 = 0
        | bRate b > 0 = (-balance) / bRate b
        | otherwise = 0
   in (b {bTokens = balance}, sleep)

spendTokens :: Bucket -> Double -> Int -> Bucket
spendTokens b0 now nbytes =
  let b = refill b0 now
   in b {bTokens = bTokens b - fromIntegral nbytes}

refill :: Bucket -> Double -> Bucket
refill b now =
  b
    { bTokens = min (bBurst b) (bTokens b + bRate b * max 0 (now - bLast b)),
      bLast = max (bLast b) now
    }
