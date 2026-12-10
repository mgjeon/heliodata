"""Execute one canonical NRT command under the shared transport budget."""
import argparse
import runpy
import sys

from heliodata.nrt_bandwidth import PRIORITIES, install

if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--priority',choices=PRIORITIES,required=True)
    parser.add_argument('--module')
    parser.add_argument('--script')
    args,remaining=parser.parse_known_args()
    if bool(args.module)==bool(args.script):parser.error('Select one module or script')
    install(args.priority)
    sys.argv=[args.module or args.script]+remaining
    if args.module:runpy.run_module(args.module,run_name='__main__')
    else:runpy.run_path(args.script,run_name='__main__')
