import asyncio
import os
import sys

# Add src directory to sys.path for imports (cogs/libs use flat imports)
sys.path.insert(0, os.path.dirname(__file__))

from bot import main

if __name__ == "__main__":
    if os.getenv("RUN_TIMESTAMP_MIGRATION") == "1":
        from migrations import (
            delete_all_index,
            migrate_add_expires_at,
            migrate_timestamps_to_date,
            migrate_to_new_settings_structure,
        )

        migrate_timestamps_to_date()
        delete_all_index()
        migrate_to_new_settings_structure()
        migrate_add_expires_at()

    asyncio.run(main())
