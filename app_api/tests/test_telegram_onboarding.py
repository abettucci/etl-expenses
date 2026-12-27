import unittest
import time
import json
from unittest.mock import Mock, patch
from botocore.exceptions import ClientError
from test_finance_balance import ApiBalanceTests


class TelegramOnboardingTests(ApiBalanceTests):
    def setUp(self):
        super().setUp()
        self.api.dynamodb.meta.client.transact_write_items = Mock()

    def link(self):
        return {'pk': 'IDENTITY_LINK#SYNTHETIC', 'sk': 'META', 'user_id': 'owner', 'ttl': int(time.time()) + 900}

    def test_creation_uses_authenticated_actor_and_does_not_audit_code(self):
        with patch.object(self.api, 'put_audit') as audit:
            result = self.api.create_identity_link('owner')
        self.assertEqual(len(result['code']), 48)
        self.assertEqual(result['expires_in_minutes'], 15)
        item = self.table.put_item.call_args.kwargs['Item']
        self.assertEqual(item['user_id'], 'owner')
        self.assertNotIn(result['code'], str(audit.call_args))

    def test_api_cannot_choose_a_different_actor(self):
        result = self.api.lambda_handler(self.event('POST', '/v1/identity-links', {'user_id': 'someone-else'}), None)
        self.assertEqual(result['statusCode'], 201)
        stored = [call.kwargs['Item'] for call in self.table.put_item.call_args_list if call.kwargs['Item']['pk'].startswith('IDENTITY_LINK#')]
        self.assertEqual(stored[0]['user_id'], 'owner')

    def test_public_chat_never_claims_and_private_errors_are_explained(self):
        for chat_type in ['group', 'private']:
            event = {'headers': {'x-telegram-bot-api-secret-token': 'synthetic-test-secret'}, 'body': json.dumps({'message': {'text': '/vincular SYNTHETIC', 'from': {'id': 123}, 'chat': {'id': 123, 'type': chat_type}}})}
            with patch.object(self.api, 'group_bot_config', return_value={'webhook_secret': 'synthetic-test-secret'}), patch.object(self.api, 'claim_telegram_identity', side_effect=self.api.ApiError(400, 'El código venció')) as claim, patch.object(self.api, '_group_bot_reply') as reply:
                result = self.api.handle_group_bot_webhook(event)
            self.assertEqual(result['statusCode'], 200)
            if chat_type == 'group':
                claim.assert_not_called(); self.assertIn('privado', reply.call_args.args[1])
            else:
                claim.assert_called_once(); self.assertEqual(reply.call_args.args[1], 'El código venció')

    def test_no_legacy_groups_can_link_atomically(self):
        self.table.query.return_value = {'Items': []}
        with patch.object(self.api, 'get_item', side_effect=[self.link(), None]), patch.object(self.api, 'put_audit'):
            result = self.api.claim_telegram_identity('SYNTHETIC', 'telegram-synthetic')
        self.assertEqual(result, {'linked_groups': 0, 'user_id': 'owner'})
        operations = self.api.dynamodb.meta.client.transact_write_items.call_args.kwargs['TransactItems']
        self.assertEqual(len(operations), 2)
        self.assertIn('attribute_not_exists(user_id)', operations[0]['Put']['ConditionExpression'])
        self.assertIn('#ttl > :now', operations[1]['Delete']['ConditionExpression'])
        self.table.put_item.assert_not_called()

    def test_expired_code_is_rejected_even_if_dynamo_ttl_has_not_deleted_it(self):
        expired = {**self.link(), 'ttl': int(time.time()) - 1}
        with patch.object(self.api, 'get_item', return_value=expired):
            with self.assertRaises(self.api.ApiError) as raised:
                self.api.claim_telegram_identity('SYNTHETIC', 'telegram-synthetic')
        self.assertEqual(raised.exception.status, 400)
        self.table.query.assert_not_called()
        self.api.dynamodb.meta.client.transact_write_items.assert_not_called()

    def test_cannot_rebind_telegram_to_another_web_account(self):
        with patch.object(self.api, 'get_item', side_effect=[self.link(), {'user_id': 'someone-else'}]):
            with self.assertRaises(self.api.ApiError) as raised:
                self.api.claim_telegram_identity('SYNTHETIC', 'telegram-synthetic')
        self.assertEqual(raised.exception.status, 409)
        self.api.dynamodb.meta.client.transact_write_items.assert_not_called()

    def test_code_consumed_in_parallel_fails_without_partial_write(self):
        self.table.query.return_value = {'Items': []}
        self.api.dynamodb.meta.client.transact_write_items.side_effect = ClientError({'Error': {'Code': 'TransactionCanceledException'}}, 'TransactWriteItems')
        with patch.object(self.api, 'get_item', side_effect=[self.link(), None]), patch.object(self.api, 'put_audit') as audit:
            with self.assertRaises(self.api.ApiError) as raised:
                self.api.claim_telegram_identity('SYNTHETIC', 'telegram-synthetic')
        self.assertEqual(raised.exception.status, 409)
        audit.assert_not_called()


class WhatsAppBotTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from test_finance_balance import ApiBalanceTests
        ApiBalanceTests.setUpClass()
        cls.api = ApiBalanceTests.api

    def signed(self, payload, secret='synthetic-secret', sign=True):
        import hashlib, hmac
        raw = json.dumps(payload)
        headers = {'x-webhook-signature': hmac.new(secret.encode(), raw.encode(), hashlib.sha256).hexdigest()} if sign else {}
        return {'headers': headers, 'body': raw}

    def call(self, event, user=None, group=None):
        with patch.dict(self.api.os.environ, {'DIVI_WHATSAPP_SHARED_SECRET': 'synthetic-secret'}), \
                patch.object(self.api, '_group_bot_user', return_value=user), patch.object(self.api, '_group_bot_chat_group', return_value=group):
            return self.api.handle_whatsapp_webhook(event)

    def test_unsigned_or_wrongly_signed_messages_are_refused(self):
        message = {'text': '/ayuda', 'sender_id': '5491100000000', 'chat_id': '5491100000000', 'chat_type': 'private'}
        for event in (self.signed(message, sign=False), self.signed(message, secret='otra')):
            with self.assertRaises(self.api.ApiError):
                self.call(event)
        with patch.dict(self.api.os.environ, {'DIVI_WHATSAPP_SHARED_SECRET': ''}), self.assertRaises(self.api.ApiError):
            self.api.handle_whatsapp_webhook(self.signed(message, secret=''))

    def test_commands_are_answered_in_the_response_and_chatter_is_ignored(self):
        base = {'sender_id': '5491100000000', 'chat_id': '12345', 'chat_type': 'group', 'from_name': 'Ana'}
        help_reply = json.loads(self.call(self.signed({**base, 'text': '/ayuda'}))['body'])['reply']
        self.assertIn('/gasto', help_reply)
        self.assertEqual(json.loads(self.call(self.signed({**base, 'text': 'hola a todos'}))['body']), {'reply': ''})

    def test_an_unlinked_person_is_told_how_to_link_and_a_group_chat_never_claims_codes(self):
        base = {'sender_id': '5491100000000', 'chat_id': '12345', 'from_name': 'Ana'}
        reply = json.loads(self.call(self.signed({**base, 'chat_type': 'group', 'text': '/gasto 100 Cena'}))['body'])['reply']
        self.assertIn('/vincular', reply)
        with patch.object(self.api, 'claim_telegram_identity') as claim:
            reply = json.loads(self.call(self.signed({**base, 'chat_type': 'group', 'text': '/vincular ABC'}))['body'])['reply']
        claim.assert_not_called()
        self.assertIn('privado', reply)

    def test_private_link_uses_the_whatsapp_identity(self):
        base = {'sender_id': '5491100000000', 'chat_id': '5491100000000', 'chat_type': 'private', 'from_name': 'Ana'}
        with patch.object(self.api, 'claim_telegram_identity', return_value={'linked_groups': 0}) as claim:
            self.call(self.signed({**base, 'text': '/vincular ABC'}))
        self.assertEqual(claim.call_args.kwargs, {'channel': 'whatsapp'})
        self.assertEqual(claim.call_args.args[:2], ('ABC', '5491100000000'))

    def test_private_chat_and_mentions_get_a_hint_but_group_chatter_does_not(self):
        base = {'sender_id': '5491100000000', 'chat_id': '12345', 'from_name': 'Ana'}
        reply = lambda payload: json.loads(self.call(self.signed({**base, **payload}))['body'])['reply']
        self.assertIn('/ayuda', reply({'chat_type': 'private', 'text': 'hola'}))
        self.assertIn('/ayuda', reply({'chat_type': 'private', 'text': ''}))
        self.assertIn('/ayuda', reply({'chat_type': 'group', 'text': '', 'is_mentioned': True}))
        self.assertEqual(reply({'chat_type': 'group', 'text': 'hola a todos'}), '')
