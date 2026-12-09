#!/usr/bin/env python3
# The release half of the test-control guard (cmake/TestControls.cmake checks the configure): reads the
# compile_commands.json of a Release configure and fails when the compile command of any published source (every
# source of the repository outside tests/) defines a test-only control, GW_|MD_|PROJ_ followed by NC_ or TC_.
#   scripts/check-release-controls.py <build>/compile_commands.json <source dir>
import json
import os
import re
import sys

CONTROL = re.compile(r'(?:^|[^A-Za-z0-9_]|[-/]D)((?:GW|MD|PROJ)_(?:NC|TC)_[A-Za-z0-9_]*)')


def main():
    if len(sys.argv) != 3:
        print('usage: check-release-controls.py <compile_commands.json> <source dir>', file=sys.stderr)
        return 2
    with open(sys.argv[1], encoding='utf-8') as f:
        entries = json.load(f)
    root = os.path.realpath(sys.argv[2])
    checked = 0
    found = []
    for e in entries:
        path = os.path.realpath(os.path.join(e.get('directory', ''), e['file']))
        rel = os.path.relpath(path, root)
        if rel.startswith('..') or rel.split(os.sep)[0] == 'tests':
            continue
        command = e['command'] if 'command' in e else ' '.join(e['arguments'])
        checked += 1
        for m in CONTROL.finditer(command):
            found.append(f'{rel}: {m.group(1)}')
    for line in found:
        print(f'::error::a test-only control reaches a published source: {line}')
    print(f'{checked} published compile commands checked, {len(found)} test-only controls')
    if checked == 0:
        print('::error::no published compile command found: the check checked nothing')
        return 1
    return 1 if found else 0


if __name__ == '__main__':
    sys.exit(main())
