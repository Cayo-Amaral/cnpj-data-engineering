import json
import getpass
from pathlib import Path

PASSWORD_FILE = Path(
    "/opt/airflow/config/simple_auth_manager_passwords.json"
)


def setup_auth():
    PASSWORD_FILE.parent.mkdir(parents=True, exist_ok=True)

    if PASSWORD_FILE.exists():
        users = json.loads(
            PASSWORD_FILE.read_text(encoding="utf-8")
        )
    else:
        users = {}

    if "avaliador" in users:
        print("Usuário avaliador já configurado.")
        return

    while True:
        password = getpass.getpass(
            "Defina a senha do avaliador: "
        )
        confirmation = getpass.getpass(
            "Confirme a senha: "
        )

        if not password:
            print("A senha não pode ser vazia.")
        elif password != confirmation:
            print("As senhas não coincidem.")
        else:
            users["avaliador"] = password
            break

    temporary_file = PASSWORD_FILE.with_suffix(".tmp")

    temporary_file.write_text(
        json.dumps(users, indent=2),
        encoding="utf-8"
    )

    temporary_file.replace(PASSWORD_FILE)

    print("Usuário avaliador configurado com sucesso.")


if __name__ == "__main__":
    setup_auth()
