package talk

// language is what people say in one language. Each phrase can stand after each
// other one, and has no emoji.
type language struct {
	phrases []string
	stops   []string // between two sentences
}

// firstWide is the first language with three bytes for most characters. Only these
// can have more than 4,096 bytes in 4,096 characters.
const firstWide = 5

var languages = []language{
	{phrases: []string{
		"are you coming tonight", "I will be there in ten minutes", "the train is late again", "can you call me later",
		"thanks for your help", "that sounds good to me", "see you tomorrow at eight", "I left the keys on the table",
		"we should do this more often", "the food was really good", "did you see the game yesterday", "let me check and tell you",
		"no problem at all", "my phone was off", "bring a jacket, it is cold", "the meeting moved to three",
		"who else is coming", "I am still at work", "happy birthday to you", "I sent it this morning",
		"good night", "on my way", "just a moment", "not today", "all good here", "what do you think",
	}, stops: []string{". ", ", ", "! ", "? ", ". ", " - "}},
	{phrases: []string{
		"¿vienes esta noche?", "llego en diez minutos", "el niño ya duerme", "mañana hablamos con calma", "muchas gracias por todo",
		"la reunión es a las tres", "¡qué buena idea!", "no te preocupes", "nos vemos en el café", "estoy en el autobús", "claro que sí", "hasta luego",
	}, stops: []string{" ", ", ", " ", "; "}},
	{phrases: []string{ // the accents are characters of their own
		"on se voit au cafe\u0301", "c'est tre\u0300s gentil", "a\u0300 demain matin", "j'ai oublie\u0301 mes cle\u0301s", "la fe\u0302te e\u0301tait super",
		"tu as mange\u0301 ?", "je suis de\u0301ja\u0300 la\u0300", "bonne journe\u0301e", "d'accord", "merci beaucoup", "on arrive biento\u0302t", "le train a du retard",
	}, stops: []string{", ", ". ", " ! ", ". "}},
	{phrases: []string{
		"ты где сейчас", "я буду через час", "спасибо большое", "давай завтра утром", "поезд опять опоздал", "всё хорошо",
		"позвони мне вечером", "мы уже дома", "очень вкусный ужин", "до встречи", "я ещё на работе", "что нового",
	}, stops: []string{". ", ", ", "! ", "? "}},
	{phrases: []string{
		"كيف حالك اليوم", "سأصل بعد قليل", "شُكْرًا جَزِيلًا", "نلتقي غدًا صباحًا", "الطعام كان لذيذًا", "أنا في الطريق",
		"اتصل بي لاحقًا", "لا مشكلة", "تصبح على خير", "أين أنتم الآن", "الاجتماع في الثالثة", "كل شيء بخير",
	}, stops: []string{". ", "، ", "! ", "، "}},
	{phrases: []string{
		"आज शाम को मिलते हैं", "मैं दस मिनट में पहुँचूँगा", "बहुत बहुत धन्यवाद", "ट्रेन फिर देर से है", "खाना बहुत अच्छा था", "कल सुबह बात करेंगे",
		"क्या हाल है", "ठीक है", "मैं अभी काम पर हूँ", "घर पहुँचकर फ़ोन करना", "शुभ रात्रि", "कोई बात नहीं", "तुम कहाँ हो", "चाय पीने चलें",
	}, stops: []string{"। ", ", ", "। ", "! "}},
	{phrases: []string{
		"今夜は来ますか", "あと十分で着きます", "ありがとうございます", "電車がまた遅れています", "明日の朝に話しましょう", "とても美味しかったです",
		"まだ仕事中です", "了解です", "おやすみなさい", "駅で待っています", "カフェで会いましょう", "鍵を忘れました", "いい天気ですね", "会議は三時からです",
	}, stops: []string{"。", "、", "！", "。"}},
	{phrases: []string{
		"你今晚来吗", "我十分钟后到", "谢谢你的帮助", "明天早上再聊", "火车又晚点了", "晚饭很好吃",
		"我还在上班", "没问题", "晚安", "在车站等你", "会议改到三点", "周末一起喝茶吧",
	}, stops: []string{"。", "，", "！", "，"}},
}

// fancy are words in letters of four bytes, as people paste them out of the tools
// that make ornamental text. They let 4,096 characters have up to 16 KB.
var fancy = []string{
	"𝓗𝓮𝓵𝓵𝓸", "𝓽𝓱𝓪𝓷𝓴𝔂𝓸𝓾", "𝓹𝓪𝓻𝓽𝔂", "𝓼𝓾𝓶𝓶𝓮𝓻", "𝓯𝓻𝓲𝓮𝓷𝓭𝓼", "𝓫𝓲𝓻𝓽𝓱𝓭𝓪𝔂", "𝐰𝐞𝐥𝐜𝐨𝐦𝐞", "𝐭𝐨𝐧𝐢𝐠𝐡𝐭",
	"𝐦𝐮𝐬𝐢𝐜", "𝐝𝐢𝐧𝐧𝐞𝐫", "𝐰𝐞𝐞𝐤𝐞𝐧𝐝", "𝐡𝐨𝐥𝐢𝐝𝐚𝐲", "𝕘𝕒𝕞𝕖", "𝕨𝕚𝕟𝕟𝕖𝕣", "𝕥𝕠𝕘𝕖𝕥𝕙𝕖𝕣", "𝕟𝕖𝕨𝕤", "𠮷野家", "𩸽定食",
}

// emojis can stand in a text. The first ones have four bytes, the others several
// code points.
var emojis = []string{
	"😀", "😂", "😍", "🙏", "👍", "🎉", "🔥", "😢", "🤔", "🥳", "🍕", "☕\ufe0f", "❤️", "👍🏽", "🙌🏿", "🇮🇳", "🇯🇵", "1️⃣",
	"👩‍💻", "🤷‍♀️", "👨‍👩‍👧‍👦", "🏳️‍🌈", "🧑🏻‍🚀",
}

const plainEmojis = 11 // of four bytes

// reactions are what people put on a message. The backend takes up to 32 bytes.
var reactions = []string{"👍", "❤️", "😂", "😮", "😢", "🙏", "🎉", "🔥", "👏🏽", "💯", "🇮🇳", "🤷‍♀️", "👨‍👩‍👧‍👦"}

// fillers are the last words of a text, by their length: they make it exactly as
// long as it must be.
var fillers = [...][]string{
	1: {"k", "y", "?", "1"},
	2: {"ok", "hi", "no", "yo", "so"},
	3: {"yes", "now", "bye", "hey", "yep", "you"},
	4: {"sure", "soon", "fine", "cool", "then", "okay"},
	5: {"great", "later", "today", "maybe", "right", "thanx"},
	6: {"thanks", "really", "coming", "sounds", "please"},
	7: {"perfect", "tonight", "morning", "already", "exactly"},
	8: {"tomorrow", "probably", "together", "actually", "anything"},
}
