{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}

-- | Named common table expressions. A statement is built as a list of them.
module Arbiter.Core.Sql.Cte
  ( Cte
  , cte
  , materialized
  , withCtes
  , withRecursiveCtes
  ) where

import Data.Text (Text)

import Arbiter.Core.Sql.QQ (sql)
import Arbiter.Core.Sql.Query (Query, ToFragment (..), raw, sepBy)

-- | One @name AS (body)@ of a @WITH@ list.
data Cte = Cte Text Text (Query ())

-- | A CTE that the planner can inline.
cte :: (ToFragment body) => Text -> body -> Cte
cte name = Cte name "AS" . toFragment

-- | A CTE that runs once, before the parts that read it.
materialized :: (ToFragment body) => Text -> body -> Cte
materialized name = Cte name "AS MATERIALIZED" . toFragment

-- | A @WITH@ clause over the CTEs, in order.
withCtes :: [Cte] -> Query ()
withCtes ctes = raw "WITH " <> cteList ctes

-- | 'withCtes' for a list in which a CTE reads itself.
withRecursiveCtes :: [Cte] -> Query ()
withRecursiveCtes ctes = raw "WITH RECURSIVE " <> cteList ctes

cteList :: [Cte] -> Query ()
cteList = sepBy ",\n" . map render
  where
    render (Cte name keyword body) =
      [sql|
        ${name} ${keyword} (
          ${body}
        )|]
