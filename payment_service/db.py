from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from payment_service.config import DB_POOL_SIZE, Settings


class Database:
    def __init__(self, settings: Settings):
        self.engine = create_async_engine(
            settings.database_url, pool_pre_ping=True,
            pool_size=DB_POOL_SIZE, max_overflow=5, pool_timeout=10,
            hide_parameters=True, connect_args={"server_settings": {
                "statement_timeout": "10000", "lock_timeout": "5000",
                "idle_in_transaction_session_timeout": "15000",
            }},
        )
        self.sessions = async_sessionmaker(self.engine, expire_on_commit=False)

    async def ping(self) -> None:
        async with self.engine.connect() as connection:
            await connection.execute(text("SELECT 1"))

    async def close(self) -> None:
        await self.engine.dispose()
