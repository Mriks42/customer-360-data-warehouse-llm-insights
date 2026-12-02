"""Brazilian first and last names for generated people.

Olist has no names, but Salesforce Contacts require a LastName and tickets need a
requester name. Lists are embedded (rather than adding Faker) to keep the generators
dependency-free and fully under the project's seed.
"""

from __future__ import annotations

import unicodedata

FIRST_NAMES: tuple[str, ...] = (
    "Ana", "Adriana", "Alice", "Aline", "Amanda", "Beatriz", "Bruna", "Camila", "Carla",
    "Carolina", "Cecília", "Clara", "Cláudia", "Daniela", "Débora", "Eduarda", "Elaine",
    "Fabiana", "Fernanda", "Flávia", "Gabriela", "Giovanna", "Helena", "Isabela", "Jéssica",
    "Joana", "Júlia", "Juliana", "Larissa", "Laura", "Letícia", "Lívia", "Luana", "Luciana",
    "Luíza", "Manuela", "Mariana", "Márcia", "Marina", "Natália", "Patrícia", "Paula",
    "Priscila", "Rafaela", "Renata", "Sabrina", "Sandra", "Simone", "Sofia", "Tatiane",
    "Valentina", "Vanessa", "Vitória", "Alexandre", "André", "Antônio", "Arthur", "Bernardo",
    "Bruno", "Caio", "Carlos", "Daniel", "Davi", "Diego", "Eduardo", "Felipe", "Fernando",
    "Gabriel", "Guilherme", "Gustavo", "Heitor", "Henrique", "Igor", "João", "Jorge", "José",
    "Leonardo", "Lucas", "Luiz", "Marcelo", "Marcos", "Mateus", "Miguel", "Murilo", "Nicolas",
    "Paulo", "Pedro", "Rafael", "Renato", "Ricardo", "Rodrigo", "Samuel", "Sérgio", "Thiago",
    "Vinícius", "Vitor", "Wagner",
)  # fmt: skip

LAST_NAMES: tuple[str, ...] = (
    "Silva", "Santos", "Oliveira", "Souza", "Rodrigues", "Ferreira", "Alves", "Pereira",
    "Lima", "Gomes", "Costa", "Ribeiro", "Martins", "Carvalho", "Almeida", "Lopes", "Soares",
    "Fernandes", "Vieira", "Barbosa", "Rocha", "Dias", "Nascimento", "Andrade", "Moreira",
    "Nunes", "Marques", "Machado", "Mendes", "Freitas", "Cardoso", "Ramos", "Gonçalves",
    "Santana", "Teixeira", "Araújo", "Pinto", "Correia", "Cavalcanti", "Monteiro", "Moura",
    "Batista", "Campos", "Castro", "Cunha", "Duarte", "Farias", "Fonseca", "Guimarães",
    "Leite", "Macedo", "Magalhães", "Medeiros", "Melo", "Miranda", "Nogueira", "Peixoto",
    "Pires", "Queiroz", "Reis", "Sales", "Sampaio", "Siqueira", "Tavares", "Valente",
    "Vasconcelos", "Xavier", "Azevedo", "Barros", "Borges", "Brito", "Coelho", "Damasceno",
    "Esteves", "Figueiredo", "Garcia", "Jesus", "Lacerda", "Matos", "Rezende",
)  # fmt: skip

# Support agents and account managers are generated people too (not customers).
AGENT_NAMES: tuple[str, ...] = (
    "Amanda R.", "Bruno T.", "Camila F.", "Diego M.", "Fernanda L.",
    "Gustavo P.", "Helena S.", "Igor C.", "Juliana A.", "Rafael N.",
)  # fmt: skip


def ascii_fold(text: str) -> str:
    """'João' -> 'joao'. Email local parts are ASCII."""
    decomposed = unicodedata.normalize("NFKD", text)
    return "".join(c for c in decomposed if not unicodedata.combining(c)).lower()
