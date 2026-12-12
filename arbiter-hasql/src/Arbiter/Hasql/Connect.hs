-- | Connection settings for arbiter-hasql.
module Arbiter.Hasql.Connect
  ( HasqlConnect (..)
  , toHasqlConnect
  , withoutPreparedStatements
  , connectPrepares
  ) where

import Data.ByteString (ByteString)
import Pqi qualified as PQ

-- | Connection settings: transport adapter (for example @Pqi.Ffi.adapter@), connection
-- string, and whether hot statements are prepared.
data HasqlConnect = HasqlConnect PQ.Adapter ByteString Bool

-- | Connection settings from a pqi adapter and a connection string, with prepared
-- statements on.
toHasqlConnect :: PQ.Adapter -> ByteString -> HasqlConnect
toHasqlConnect adapter connStr = HasqlConnect adapter connStr True

-- | Turn prepared statements off, for a pooler that does not support them, such as
-- PgBouncer in transaction mode.
withoutPreparedStatements :: HasqlConnect -> HasqlConnect
withoutPreparedStatements (HasqlConnect adapter connStr _) = HasqlConnect adapter connStr False

-- | Whether an env opened with these settings prepares hot statements.
connectPrepares :: HasqlConnect -> Bool
connectPrepares (HasqlConnect _ _ prepares) = prepares
