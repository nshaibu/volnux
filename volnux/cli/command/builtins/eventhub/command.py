from volnux.cli.command.base import BaseCommand, CommandCategory
from volnux.cli.command.mixins import SubCommandMixin

from .subcommands import (
    ConfigSubCommand,
    InfoSubCommand,
    LoginSubCommand,
    LogoutSubCommand,
    PackSubCommand,
    PushSubCommand,
    SearchSubCommand,
    TransferSubCommand,
    VisibilitySubCommand,
    WhoamiSubCommand,
    YankSubCommand,
)


class EventHubCommand(SubCommandMixin, BaseCommand):
    """Interact with the EventHub package registry."""

    category = CommandCategory.DEVELOPMENT
    name = "eventhub"
    help = "Authenticate with EventHub and publish or manage event packages"

    subcommands = {
        "login": LoginSubCommand,
        "logout": LogoutSubCommand,
        "whoami": WhoamiSubCommand,
        "config": ConfigSubCommand,
        "pack": PackSubCommand,
        "push": PushSubCommand,
        "publish": PushSubCommand,
        "yank": YankSubCommand,
        "visibility": VisibilitySubCommand,
        "transfer": TransferSubCommand,
        "info": InfoSubCommand,
        "search": SearchSubCommand,
    }
