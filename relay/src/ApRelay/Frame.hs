module ApRelay.Frame (buildFrame, parseFrame, classify) where

import ApRelay.Topics (Proto (..))
import Data.Bits ((.|.), shiftL)
import Data.ByteString (ByteString)
import qualified Data.ByteString as BS
import Data.Word (Word16, Word8)

pppIpv4, pppIpv6 :: Word16
pppIpv4 = 0x0021
pppIpv6 = 0x0057

buildFrame :: ByteString -> ByteString
buildFrame pkt =
  BS.pack [0xFF, 0x03, fromIntegral (proto `div` 256), fromIntegral (proto `mod` 256)] <> pkt
  where
    proto = case BS.uncons pkt of
      Just (b, _) | b >= 0x60 && b < 0x70 -> pppIpv6
      _ -> pppIpv4

parseFrame :: ByteString -> Either String (Word16, ByteString)
parseFrame bs = case BS.unpack (BS.take 4 bs) of
  [0xFF, 0x03, hi, lo] ->
    let p = (fromIntegral hi `shiftL` 8) .|. (fromIntegral lo :: Word16)
     in Right (p, BS.drop 4 bs)
  _ -> Left "bad PPP frame header"

classify :: ByteString -> Proto
classify pkt
  | Just 4 <- version = case byteAt pkt 9 of
      Just 1 -> Icmp
      n -> maybe Other byNumber n
  | Just 6 <- version = case byteAt pkt 6 of
      Just 58 -> Icmp
      n -> maybe Other byNumber n
  | otherwise = Other
  where
    version = fmap (`div` 16) (byteAt pkt 0)

byNumber :: Word8 -> Proto
byNumber 2 = Igmp
byNumber 6 = Tcp
byNumber 17 = Udp
byNumber 47 = Gre
byNumber 50 = Esp
byNumber 51 = Ah
byNumber 132 = Sctp
byNumber _ = Other

byteAt :: ByteString -> Int -> Maybe Word8
byteAt bs i
  | i < BS.length bs = Just (BS.index bs i)
  | otherwise = Nothing
