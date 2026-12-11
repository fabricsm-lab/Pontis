"""Screenshots of the mockups with the local Chrome (headless), 2x resolution: python3 shoot.py"""
import pathlib, subprocess
here = pathlib.Path(__file__).resolve().parent
chrome = '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome'
for n in ['profile', 'message', 'inbound', 'dryrun', 'console', 'template']:
	subprocess.run([chrome, '--headless=new', '--disable-gpu', '--hide-scrollbars', '--force-device-scale-factor=2',
		'--window-size=1200,820', f'--screenshot={here}/mockup_{n}.png', (here / f'{n}.html').as_uri()],
		check=True, capture_output=True)
	print('mockup_%s.png' % n)
