"""batch replay of

Revision ID: 4aa716e826fd
Revises: 3bfe2a44b75f
Create Date: 2026-12-08 15:54:15.912145

只新增 batch.replay_of_id。autogenerate 会扫描到目标库里的采集结果表，
这里手工裁剪，避免误删业务数据表。
"""
from __future__ import annotations

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

revision: str = '4aa716e826fd'
down_revision: Union[str, None] = '3bfe2a44b75f'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    with op.batch_alter_table('batch') as batch_op:
        batch_op.add_column(sa.Column('replay_of_id', sa.Integer(), nullable=True))
        batch_op.create_foreign_key(
            'fk_batch_replay_of',
            'batch',
            ['replay_of_id'],
            ['id'],
            ondelete='SET NULL',
        )


def downgrade() -> None:
    with op.batch_alter_table('batch') as batch_op:
        batch_op.drop_constraint('fk_batch_replay_of', type_='foreignkey')
        batch_op.drop_column('replay_of_id')
