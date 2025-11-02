#!/usr/bin/env python3
"""Main entry point for the Auditel Couchbase import application.
This file also runs the benchmarker at the end of the import flow.
"""

import asyncio
import sys
from pathlib import Path

# Add src directory to Python path, so we can run this file directly
# retaining logger configuration from app.py
src_path = Path(__file__).parent / "src"
sys.path.insert(0, str(src_path))

from auditel.app import AuditelApp  # type: ignore # noqa: E402


async def main():
    """Main entry point."""
    app = AuditelApp()

    try:
        await app.run()
    except KeyboardInterrupt:
        print("\n🛑 Import interrupted by user")
        sys.exit(1)
    except Exception as e:
        print(f"💥 Fatal error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    asyncio.run(main())
