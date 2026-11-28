"""Compatibility entrypoint for the complete Termux web console."""
import os
from pathlib import Path
if __name__ == '__main__' and (Path(os.environ.get('AYCF_STATE_DIR', str(Path.home() / '.local/share/aycf'))) / 'planner.down').exists():
    print('AYCF is off. Use Start in Admin Hub.')
    raise SystemExit(0)
from termux.runtime import create_web_app

create_app = create_web_app
app = create_app()

if __name__ == "__main__":
    app.run(host=os.environ.get("AYCF_BIND_HOST", "127.0.0.1"), port=int(os.environ.get("PORT", "8080")))
