"""English text templates for generated support tickets.

Slots: {first_name} {order_phrase} {category} {days_late} {estimated_date} {agent_name}.
Tone follows severity: neutral (baseline questions), mild, frustrated, angry. The same
severity label goes to the ground-truth file, so Phase 6's sentiment tagging can be
compared against what the generator intended.
"""

from __future__ import annotations

SUBJECTS: dict[str, tuple[str, ...]] = {
    "delivery_delay": ("Where is my order?", "Order not delivered yet", "Late delivery"),
    "product_quality": ("Product stopped working", "Poor quality product", "Defective item"),
    "damaged_item": ("Item arrived damaged", "Broken product received", "Damaged package"),
    "wrong_item": ("Wrong item delivered", "I received the wrong product", "Order mix-up"),
    "missing_item": ("Item missing from my order", "Incomplete order", "Missing product"),
    "refund_request": ("Refund request", "I want my money back", "Requesting a refund"),
    "order_status": ("Order status", "Question about my order", "Tracking information"),
    "payment_question": ("Payment question", "Charged twice?", "Question about installments"),
    "invoice_request": ("Invoice request", "Need an invoice (nota fiscal)", "Receipt for my order"),
    "address_change": ("Change delivery address", "Wrong address on order", "Address update"),
    "return_request": ("Return request", "How do I return an item?", "Exchange question"),
}

# delivery_delay has two situations: still waiting, or arrived late.
DELIVERY_WAITING: dict[str, tuple[str, ...]] = {
    "mild": (
        "Hi, {order_phrase} was supposed to arrive by {estimated_date} and I haven't received "
        "it yet. Could you check where it is?",
        "Hello, the {category} I ordered was due on {estimated_date}. Any update on delivery?",
    ),
    "frustrated": (
        "{order_phrase} is already {days_late} days past the delivery date ({estimated_date}) and "
        "the tracking hasn't changed. This is really frustrating. When will it arrive?",
        "I was promised delivery by {estimated_date}. It's now {days_late} days late and nobody "
        "has told me anything. Please sort this out.",
    ),
    "angry": (
        "This is unacceptable. {order_phrase} should have arrived on {estimated_date}. I've been "
        "waiting {days_late} days past that date with no explanation. I want an answer today.",
        "Worst delivery experience ever. {days_late} days late, no updates, no tracking. If this "
        "isn't resolved I'll cancel and never buy here again.",
    ),
}
DELIVERY_ARRIVED_LATE: dict[str, tuple[str, ...]] = {
    "mild": (
        "Hi, {order_phrase} finally arrived, but {days_late} days after the estimated date. Just "
        "letting you know.",
        "My {category} arrived {days_late} days late. Not a big deal, but please improve this.",
    ),
    "frustrated": (
        "{order_phrase} arrived {days_late} days after {estimated_date}. I needed it earlier and "
        "the delay caused me problems. Is there any compensation?",
        "The {category} came {days_late} days late. I'm disappointed with the delivery service.",
    ),
    "angry": (
        "{order_phrase} arrived {days_late} days late! Completely unacceptable. I bought it for a "
        "specific date and the delay ruined everything. I want compensation.",
        "{days_late} days late. Terrible service. I will not recommend this store to anyone.",
    ),
}

COMPLAINT_OPENINGS: dict[str, dict[str, tuple[str, ...]]] = {
    "product_quality": {
        "frustrated": (
            "The {category} from {order_phrase} has poor quality. It doesn't work as described.",
            "I'm not happy with the {category}. It stopped working after a few days.",
        ),
        "angry": (
            "The {category} is garbage. It broke on the first use. I want a replacement or a "
            "refund immediately.",
            "Terrible quality. The {category} from {order_phrase} is nothing like the photos.",
        ),
    },
    "damaged_item": {
        "frustrated": (
            "{order_phrase} arrived with the box crushed and the {category} is damaged.",
            "The {category} came broken. Please tell me how to get a replacement.",
        ),
        "angry": (
            "The {category} arrived completely smashed. Clearly nobody cared about packaging. I "
            "want this fixed now.",
            "Received a broken {category}. This is the last time I order from you.",
        ),
    },
    "wrong_item": {
        "frustrated": (
            "I received the wrong product in {order_phrase}. I ordered a {category}.",
            "The item in the box is not what I ordered. Please send the correct {category}.",
        ),
        "angry": (
            "You sent me the wrong item! I ordered a {category} and got something else entirely. "
            "Fix this immediately.",
            "Wrong product delivered and I needed the {category} urgently. Very angry.",
        ),
    },
    "missing_item": {
        "frustrated": (
            "{order_phrase} arrived incomplete. The {category} is missing from the package.",
            "Only part of my order arrived. Where is the rest?",
        ),
        "angry": (
            "I paid for my whole order and half of it is missing. This is ridiculous.",
            "The {category} was never in the box. I want it sent today or my money back.",
        ),
    },
    "refund_request": {
        "frustrated": (
            "I'd like a refund for {order_phrase}. The {category} didn't meet my expectations.",
            "Please refund my purchase. I'm not satisfied with the {category}.",
        ),
        "angry": (
            "I want a full refund for {order_phrase} right now. Awful product, awful service.",
            "Refund me immediately. I've had enough of this store.",
        ),
    },
}

BASELINE_OPENINGS: dict[str, tuple[str, ...]] = {
    "order_status": (
        "Hi, could you tell me the current status of {order_phrase}?",
        "Hello, I'd like to know when {order_phrase} will be shipped.",
    ),
    "payment_question": (
        "Hi, I see two charges on my card for {order_phrase}. Can you confirm?",
        "Hello, can I change the number of installments for my payment?",
    ),
    "invoice_request": (
        "Hello, could you send me the invoice (nota fiscal) for {order_phrase}?",
        "Hi, I need a receipt for my {category} purchase for my company.",
    ),
    "address_change": (
        "Hi, I made a mistake in the delivery address for {order_phrase}. Can I change it?",
        "Hello, I'm moving next week. Can the {category} be delivered to a new address?",
    ),
    "return_request": (
        "Hi, how do I return the {category}? It doesn't fit what I need.",
        "Hello, what is the return policy? I'd like to exchange {order_phrase}.",
    ),
}

CUSTOMER_FOLLOW_UPS: dict[str, tuple[str, ...]] = {
    "neutral": ("Thanks. Any update?", "Ok, I'll wait for your reply.", "Got it, thanks."),
    "mild": ("Thanks for checking. Any news?", "Ok, please keep me posted."),
    "frustrated": (
        "Still no update. Please give me a real answer.",
        "That doesn't solve my problem. What are the next steps?",
    ),
    "angry": (
        "This is the second time I'm writing. Nobody is helping me!",
        "I'm still waiting. If I don't hear back today I'll file a complaint.",
    ),
}

AGENT_FIRST_REPLIES: dict[str, tuple[str, ...]] = {
    "default": (
        "Hi {first_name}, thank you for contacting us. I'm {agent_name} and I'm looking into "
        "this now. I'll get back to you shortly.",
        "Hello {first_name}, sorry for the trouble. I've opened a case with the seller and will "
        "update you as soon as I hear back. - {agent_name}",
    ),
    "delivery_delay": (
        "Hi {first_name}, I'm sorry about the delay. I've contacted the carrier and asked for an "
        "urgent update on your delivery. - {agent_name}",
    ),
}

AGENT_FOLLOW_UPS: tuple[str, ...] = (
    "Thanks for your patience, {first_name}. I'm still waiting for an answer from the seller "
    "and will update you as soon as I have it. - {agent_name}",
    "Hi {first_name}, I understand your frustration. I've escalated your case to our logistics "
    "team. - {agent_name}",
    "Sorry for the wait, {first_name}. Your case is a priority and I'm following up today.",
)

AGENT_RESOLUTIONS: dict[str, tuple[str, ...]] = {
    "delivery_delay": (
        "Hi {first_name}, the carrier confirmed delivery. As an apology we've added a discount "
        "coupon to your account. - {agent_name}",
        "Your package has been delivered. Sorry again for the delay. - {agent_name}",
    ),
    "product_quality": ("We've arranged a replacement with the seller. - {agent_name}",),
    "damaged_item": (
        "A replacement is on its way and you can keep the damaged item. - {agent_name}",
    ),
    "wrong_item": ("The correct item has been shipped; a courier will collect the wrong one.",),
    "missing_item": ("The missing item has been shipped separately. - {agent_name}",),
    "refund_request": ("Your refund has been processed and will appear in 5-10 business days.",),
    "order_status": (
        "Your order is on its way; the tracking link is in your email. - {agent_name}",
    ),
    "payment_question": (
        "We checked: there's only one charge; the other was a pre-authorization.",
    ),
    "invoice_request": ("The invoice has been sent to your email. - {agent_name}",),
    "address_change": ("The delivery address has been updated. - {agent_name}",),
    "return_request": ("We've emailed you a prepaid return label. - {agent_name}",),
}

MONTHS = (
    "January", "February", "March", "April", "May", "June",
    "July", "August", "September", "October", "November", "December",
)  # fmt: skip
