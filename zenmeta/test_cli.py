import unittest
from unittest.mock import patch

from click.testing import CliRunner

import cli


class HelpTests(unittest.TestCase):
    def test_subcommand_help_skips_portal_setup(self):
        runner = CliRunner()
        with patch.object(cli, 'config_log') as log, \
                patch.object(cli, 'set_invenio') as invenio, \
                patch.object(cli, 'set_zenodo') as zenodo, \
                patch.object(cli, 'get_token', side_effect=FileNotFoundError) as token:
            for options in ([], ['--zenodo', '--production']):
                for name in cli.zen.commands:
                    with self.subTest(options=options, name=name):
                        result = runner.invoke(cli.zen, options + [name, '--help'])
                        self.assertEqual(result.exit_code, 0, result.exception)
                        self.assertIn('Usage:', result.output)
            log.assert_not_called()
            invenio.assert_not_called()
            zenodo.assert_not_called()
            token.assert_not_called()

    def test_command_still_loads_token(self):
        with patch.object(cli, 'config_log'), \
                patch.object(cli, 'get_token', side_effect=FileNotFoundError) as token:
            result = CliRunner().invoke(cli.zen, ['--zenodo', '--production', 'list'])
            self.assertIsInstance(result.exception, FileNotFoundError)
            token.assert_called_once_with('zenodo', True)

    def test_explicit_token_reaches_command_without_file_lookup(self):
        with patch.object(cli, 'config_log'), \
                patch.object(cli, 'get_token') as token, \
                patch.object(cli, 'get_records', return_value=[]) as records:
            result = CliRunner().invoke(
                cli.zen, ['--zenodo', '--token', 'example', 'list', '--mode', 'bibtex']
            )
            self.assertEqual(result.exit_code, 0, result.exception)
            token.assert_not_called()
            records.assert_called_once()
            self.assertEqual(records.call_args[0][0].obj['token'], 'example')
