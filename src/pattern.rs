//! The regular expressions of the redaction contract, run as written without a regex crate: the
//! RE2 subset they use, compiled to a small program and matched in one pass over the text, so
//! a hostile string costs time in proportion to its length. Leftmost match, first alternative
//! first, as Perl, RE2 and JavaScript agree.

use std::cell::RefCell;

/// A set of characters: ASCII by bit, and whether characters beyond ASCII belong.
#[derive(Clone, Copy, PartialEq, Default, Debug)]
struct Class {
    ascii: u128,
    other: bool,
}

impl Class {
    fn of(chars: &str) -> Class {
        Class { ascii: chars.bytes().fold(0, |set, b| set | 1 << b), other: false }
    }

    fn range(from: u8, to: u8) -> u128 {
        (from..=to).fold(0, |set, b| set | 1 << b)
    }

    fn not(self) -> Class {
        Class { ascii: !self.ascii, other: !self.other }
    }

    fn or(self, with: Class) -> Class {
        Class { ascii: self.ascii | with.ascii, other: self.other | with.other }
    }

    fn has(self, byte: u8) -> bool {
        if byte < 128 { self.ascii >> byte & 1 == 1 } else { self.other }
    }

    fn fold_case(mut self) -> Class {
        for (lower, upper) in (b'a'..=b'z').zip(b'A'..=b'Z') {
            if self.has(lower) || self.has(upper) {
                self.ascii |= 1 << lower | 1 << upper;
            }
        }
        self
    }
}

const SPACE: &str = " \t\n\r\x0b\x0c";

fn word() -> Class {
    Class {
        ascii: Class::range(b'a', b'z') | Class::range(b'A', b'Z') | Class::range(b'0', b'9') | 1 << b'_',
        other: false,
    }
}

fn digit() -> Class {
    Class { ascii: Class::range(b'0', b'9'), other: false }
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Assert {
    Word,
    Start,
    End,
}

#[derive(Debug)]
enum Node {
    Class(Class),
    Cat(Vec<Node>),
    Alt(Vec<Node>),
    Repeat {
        node: Box<Node>,
        min: u32,
        max: Option<u32>,
        greedy: bool,
    },
    /// The capture group's number, when it captures.
    Group(Box<Node>, Option<usize>),
    Assert(Assert),
}

struct Parser<'a> {
    src: &'a [u8],
    at: usize,
    groups: usize,
    fold: bool,
}

impl Parser<'_> {
    fn peek(&self) -> Option<u8> {
        self.src.get(self.at).copied()
    }

    fn eat(&mut self, byte: u8) -> bool {
        let found = self.peek() == Some(byte);
        self.at += usize::from(found);
        found
    }

    fn class(&self, class: Class) -> Node {
        Node::Class(if self.fold { class.fold_case() } else { class })
    }

    fn alt(&mut self) -> Option<Node> {
        let mut branches = vec![self.cat()?];
        while self.eat(b'|') {
            branches.push(self.cat()?);
        }
        Some(if branches.len() == 1 { branches.pop()? } else { Node::Alt(branches) })
    }

    fn cat(&mut self) -> Option<Node> {
        let mut parts = Vec::new();
        while self.peek().is_some_and(|b| b != b'|' && b != b')') {
            let atom = self.atom()?;
            parts.push(self.repeat(atom)?);
        }
        Some(Node::Cat(parts))
    }

    fn number(&mut self) -> Option<u32> {
        let start = self.at;
        while self.peek().is_some_and(|b| b.is_ascii_digit()) {
            self.at += 1;
        }
        std::str::from_utf8(&self.src[start..self.at]).ok()?.parse().ok().filter(|n| *n <= 1000)
    }

    fn repeat(&mut self, atom: Node) -> Option<Node> {
        let (min, max) = match self.peek() {
            Some(b'*') => (0, None),
            Some(b'+') => (1, None),
            Some(b'?') => (0, Some(1)),
            Some(b'{') if self.src.get(self.at + 1).is_some_and(u8::is_ascii_digit) => {
                self.at += 1;
                let min = self.number()?;
                let max = match self.eat(b',') {
                    true if self.peek() == Some(b'}') => None,
                    true => Some(self.number()?),
                    false => Some(min),
                };
                if self.peek() != Some(b'}') || max.is_some_and(|max| max < min) {
                    return None;
                }
                (min, max)
            }
            _ => return Some(atom),
        };
        self.at += 1;
        let greedy = !self.eat(b'?');
        Some(Node::Repeat { node: Box::new(atom), min, max, greedy })
    }

    fn escape(&mut self) -> Option<Result<Class, Assert>> {
        let byte = self.peek()?;
        self.at += 1;
        Some(Ok(match byte {
            b's' => Class::of(SPACE),
            b'S' => Class::of(SPACE).not(),
            b'd' => digit(),
            b'D' => digit().not(),
            b'w' => word(),
            b'W' => word().not(),
            b't' => Class::of("\t"),
            b'n' => Class::of("\n"),
            b'r' => Class::of("\r"),
            b'b' => return Some(Err(Assert::Word)),
            b if b.is_ascii_alphanumeric() => return None,
            b if b < 128 => Class { ascii: 1 << b, other: false },
            _ => return None,
        }))
    }

    fn bracket(&mut self) -> Option<Class> {
        let negated = self.eat(b'^');
        let mut class = Class::default();
        let mut first = true;
        loop {
            let byte = self.peek()?;
            self.at += 1;
            let single = match byte {
                b']' if !first => break,
                b'\\' => match self.escape()? {
                    Ok(set) if set.ascii.count_ones() == 1 && !set.other => set.ascii.trailing_zeros() as u8,
                    Ok(set) => {
                        class = class.or(set);
                        first = false;
                        continue;
                    }
                    Err(_) => return None,
                },
                b if b < 128 => b,
                _ => return None,
            };
            first = false;
            if self.peek() == Some(b'-') && self.src.get(self.at + 1).is_some_and(|b| *b != b']') {
                self.at += 1;
                let to = match self.peek()? {
                    b'\\' => {
                        self.at += 1;
                        self.peek()?
                    }
                    b => b,
                };
                self.at += 1;
                if to < single || to >= 128 {
                    return None;
                }
                class.ascii |= Class::range(single, to);
            } else {
                class.ascii |= 1 << single;
            }
        }
        let class = if self.fold { class.fold_case() } else { class };
        Some(if negated { class.not() } else { class })
    }

    fn atom(&mut self) -> Option<Node> {
        let byte = self.peek()?;
        self.at += 1;
        Some(match byte {
            b'(' => {
                let capture = if self.src[self.at..].starts_with(b"?:") {
                    self.at += 2;
                    None
                } else if self.peek() == Some(b'?') {
                    return None;
                } else {
                    self.groups += 1;
                    Some(self.groups)
                };
                let inner = self.alt()?;
                if !self.eat(b')') {
                    return None;
                }
                Node::Group(Box::new(inner), capture)
            }
            b'[' => Node::Class(self.bracket()?),
            b'.' => Node::Class(Class::of("\n").not()),
            b'^' => Node::Assert(Assert::Start),
            b'$' => Node::Assert(Assert::End),
            b'\\' => match self.escape()? {
                Ok(class) => self.class(class),
                Err(assert) => Node::Assert(assert),
            },
            b'*' | b'+' | b'?' | b')' => return None,
            b if b < 128 => self.class(Class { ascii: 1 << b, other: false }),
            _ => return None,
        })
    }
}

#[derive(Clone, Copy, Debug)]
enum Inst {
    Class(Class),
    /// Try the first, then the second.
    Split(usize, usize),
    Jmp(usize),
    Save(usize),
    Assert(Assert),
    Match,
}

/// The start and end of the whole match, then of groups 1 and 2; `usize::MAX` for a group that
/// took no part.
pub(crate) type Captures = [usize; 6];

#[derive(Clone, Copy)]
struct Thread {
    pc: usize,
    caps: Captures,
}

#[derive(Default)]
struct Scratch {
    now: Vec<Thread>,
    next: Vec<Thread>,
    seen: Vec<u64>,
    step: u64,
    stack: Vec<Thread>,
}

thread_local! {
    static SCRATCH: RefCell<Scratch> = RefCell::new(Scratch::default());
}

pub(crate) struct Pattern {
    program: Vec<Inst>,
    /// The characters a match can start with; `None` when it can start with nothing consumed.
    first: Option<Class>,
    need: Need,
}

fn emit(node: &Node, out: &mut Vec<Inst>) {
    match node {
        Node::Class(class) => out.push(Inst::Class(*class)),
        Node::Assert(assert) => out.push(Inst::Assert(*assert)),
        Node::Cat(parts) => parts.iter().for_each(|part| emit(part, out)),
        Node::Group(inner, capture) => {
            let slots = capture.filter(|n| *n <= 2).map(|n| (n * 2, n * 2 + 1));
            out.extend(slots.map(|s| Inst::Save(s.0)));
            emit(inner, out);
            out.extend(slots.map(|s| Inst::Save(s.1)));
        }
        Node::Alt(branches) => {
            let mut jumps = Vec::new();
            for (i, branch) in branches.iter().enumerate() {
                let split = out.len();
                if i + 1 < branches.len() {
                    out.push(Inst::Split(split + 1, 0));
                }
                emit(branch, out);
                if i + 1 < branches.len() {
                    jumps.push(out.len());
                    out.push(Inst::Jmp(0));
                    out[split] = Inst::Split(split + 1, out.len());
                }
            }
            let end = out.len();
            jumps.into_iter().for_each(|at| out[at] = Inst::Jmp(end));
        }
        Node::Repeat { node, min, max, greedy } => {
            let fork = |body: usize, out_of: usize| {
                if *greedy { Inst::Split(body, out_of) } else { Inst::Split(out_of, body) }
            };
            for _ in 0..*min {
                emit(node, out);
            }
            match max {
                None => {
                    let split = out.len();
                    out.push(Inst::Jmp(0));
                    emit(node, out);
                    out.push(Inst::Jmp(split));
                    out[split] = fork(split + 1, out.len());
                }
                Some(max) => {
                    let mut splits = Vec::new();
                    for _ in *min..*max {
                        splits.push(out.len());
                        out.push(Inst::Jmp(0));
                        emit(node, out);
                    }
                    let end = out.len();
                    splits.into_iter().for_each(|at| out[at] = fork(at + 1, end));
                }
            }
        }
    }
}

/// The characters `node` can start with, and whether it can match nothing.
fn first(node: &Node) -> (Class, bool) {
    match node {
        Node::Class(class) => (*class, false),
        Node::Assert(_) => (Class::default(), true),
        Node::Group(inner, _) => first(inner),
        Node::Repeat { node, min, .. } => (first(node).0, *min == 0 || first(node).1),
        Node::Alt(branches) => {
            branches.iter().map(first).fold((Class::default(), false), |a, b| (a.0.or(b.0), a.1 || b.1))
        }
        Node::Cat(parts) => {
            let mut set = Class::default();
            for part in parts {
                let (class, empty) = first(part);
                set = set.or(class);
                if !empty {
                    return (set, false);
                }
            }
            (set, true)
        }
    }
}

/// What every match holds, checked against the text before the program runs.
#[derive(Debug)]
enum Need {
    /// One of these ASCII characters.
    Set(u128),
    /// These characters in a row.
    Run(Vec<Class>),
    All(Vec<Need>),
    Any(Vec<Need>),
}

fn need(node: &Node) -> Need {
    match node {
        Node::Class(class) if !class.other => Need::Set(class.ascii),
        Node::Class(_) | Node::Assert(_) => Need::All(Vec::new()),
        Node::Group(inner, _) => need(inner),
        Node::Repeat { node, min, .. } => {
            if *min == 0 {
                Need::All(Vec::new())
            } else {
                need(node)
            }
        }
        Node::Alt(branches) => Need::Any(branches.iter().map(need).collect()),
        Node::Cat(parts) => {
            let mut all = Vec::new();
            let mut run: Vec<Class> = Vec::new();
            let close = |run: &mut Vec<Class>, all: &mut Vec<Need>| match run.len() {
                0 => {}
                1 => all.push(Need::Set(run.pop().map_or(0, |c| c.ascii))),
                _ => all.push(Need::Run(std::mem::take(run))),
            };
            for part in parts {
                match part {
                    Node::Class(class) if !class.other && class.ascii.count_ones() <= 2 => run.push(*class),
                    other => {
                        close(&mut run, &mut all);
                        match need(other) {
                            Need::All(inner) => all.extend(inner),
                            one => all.push(one),
                        }
                    }
                }
            }
            close(&mut run, &mut all);
            Need::All(all)
        }
    }
}

impl Need {
    fn holds(&self, letters: u128, text: &[u8]) -> bool {
        match self {
            Need::Set(set) => set & letters != 0,
            Need::Run(run) => {
                run.iter().all(|c| c.ascii & letters != 0)
                    && text.windows(run.len()).any(|w| w.iter().zip(run).all(|(b, c)| c.has(*b)))
            }
            Need::All(all) => all.iter().all(|n| n.holds(letters, text)),
            Need::Any(any) => any.iter().any(|n| n.holds(letters, text)),
        }
    }
}

/// The ASCII characters `text` holds, to rule a pattern out without running it.
pub(crate) fn letters(text: &str) -> u128 {
    text.bytes().filter(|b| *b < 128).fold(0, |set, b| set | 1 << b)
}

impl Pattern {
    /// `None` for syntax outside the subset: lookaround, backreferences, named groups, Unicode classes.
    pub(crate) fn new(source: &str, ignore_case: bool) -> Option<Pattern> {
        let mut parser = Parser { src: source.as_bytes(), at: 0, groups: 0, fold: ignore_case };
        let tree = parser.alt()?;
        if parser.at != source.len() {
            return None;
        }
        let mut program = Vec::new();
        emit(&tree, &mut program);
        program.push(Inst::Match);
        let (class, empty) = first(&tree);
        Some(Pattern { program, first: (!empty).then_some(class), need: need(&tree) })
    }

    /// False when `text`, whose ASCII characters are `letters`, cannot hold a match.
    pub(crate) fn may_match(&self, letters: u128, text: &str) -> bool {
        self.need.holds(letters, text.as_bytes())
    }

    pub(crate) fn is_match(&self, text: &str) -> bool {
        self.find(text, 0).is_some()
    }

    /// The leftmost match starting at or after `from`.
    pub(crate) fn find(&self, text: &str, from: usize) -> Option<Captures> {
        SCRATCH.with(|scratch| match scratch.try_borrow_mut() {
            Ok(mut scratch) => self.run(text.as_bytes(), from, &mut scratch),
            Err(_) => self.run(text.as_bytes(), from, &mut Scratch::default()),
        })
    }

    fn run(&self, text: &[u8], from: usize, scratch: &mut Scratch) -> Option<Captures> {
        let Scratch { now, next, seen, step, stack } = scratch;
        if seen.len() < self.program.len() {
            seen.resize(self.program.len(), 0);
        }
        now.clear();
        let mut found = None;
        let mut at = from;
        *step += 1;
        loop {
            if now.is_empty() {
                if found.is_some() {
                    break;
                }
                if let Some(first) = self.first {
                    match text[at.min(text.len())..].iter().position(|b| first.has(*b)) {
                        Some(skip) => at += skip,
                        None => break,
                    }
                }
            }
            if found.is_none() {
                let mut caps = [usize::MAX; 6];
                caps[0] = at;
                self.add(now, seen, *step, stack, Thread { pc: 0, caps }, text, at);
            }
            let byte = text.get(at).copied();
            let width = match byte {
                Some(b) if b >= 0xf0 => 4,
                Some(b) if b >= 0xe0 => 3,
                Some(b) if b >= 0xc0 => 2,
                _ => 1,
            };
            *step += 1;
            next.clear();
            for thread in now.iter() {
                match self.program[thread.pc] {
                    Inst::Class(class) if byte.is_some_and(|b| class.has(b)) => {
                        let moved = Thread { pc: thread.pc + 1, caps: thread.caps };
                        self.add(next, seen, *step, stack, moved, text, at + width);
                    }
                    Inst::Match => {
                        let mut caps = thread.caps;
                        caps[1] = at;
                        found = Some(caps);
                        break;
                    }
                    _ => {}
                }
            }
            std::mem::swap(now, next);
            if byte.is_none() {
                break;
            }
            at += width;
        }
        found
    }

    /// Adds a thread and everything it reaches without reading a character, in priority order.
    #[allow(clippy::too_many_arguments)]
    fn add(
        &self,
        list: &mut Vec<Thread>,
        seen: &mut [u64],
        step: u64,
        stack: &mut Vec<Thread>,
        thread: Thread,
        text: &[u8],
        at: usize,
    ) {
        stack.clear();
        stack.push(thread);
        while let Some(mut thread) = stack.pop() {
            if seen[thread.pc] == step {
                continue;
            }
            seen[thread.pc] = step;
            match self.program[thread.pc] {
                Inst::Jmp(to) => stack.push(Thread { pc: to, ..thread }),
                Inst::Split(first, second) => {
                    stack.push(Thread { pc: second, ..thread });
                    stack.push(Thread { pc: first, ..thread });
                }
                Inst::Save(slot) => {
                    thread.caps[slot] = at;
                    stack.push(Thread { pc: thread.pc + 1, ..thread });
                }
                Inst::Assert(assert) => {
                    let is_word = |i: Option<usize>| i.and_then(|i| text.get(i)).is_some_and(|b| word().has(*b));
                    let holds = match assert {
                        Assert::Start => at == 0,
                        Assert::End => at >= text.len(),
                        Assert::Word => is_word(at.checked_sub(1)) != is_word(Some(at)),
                    };
                    if holds {
                        stack.push(Thread { pc: thread.pc + 1, ..thread });
                    }
                }
                Inst::Class(_) | Inst::Match => list.push(thread),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn found(pattern: &str, text: &str) -> Option<String> {
        let caps = Pattern::new(pattern, false).unwrap().find(text, 0)?;
        Some(text[caps[0]..caps[1]].to_owned())
    }

    #[test]
    fn leftmost_and_first_alternative_first() {
        assert_eq!(found("a+", "xaaay").as_deref(), Some("aaa"));
        assert_eq!(found("a+?", "xaaay").as_deref(), Some("a"));
        assert_eq!(found("ab|abc", "xabc").as_deref(), Some("ab"));
        assert_eq!(found("(?:ab|a)c", "ac abc").as_deref(), Some("ac"));
        assert_eq!(found("[a-c]{2,3}", "abcabc").as_deref(), Some("abc"));
        assert_eq!(found(r"\bcat\b", "concat cat").as_deref(), Some("cat"));
        assert_eq!(found(r"x[\s\S]*?y|x[\s\S]*$", "ax\nby z").as_deref(), Some("x\nby"));
        assert_eq!(found(r"x[\s\S]*?y|x[\s\S]*$", "ax\nb").as_deref(), Some("x\nb"));
        assert_eq!(found("[^ ]+", "é1 x").as_deref(), Some("é1"));
        assert_eq!(found("a{2}", "a"), None);
    }

    #[test]
    fn groups_and_case() {
        let pattern = Pattern::new(r"(bearer)[ \t]+([a-z0-9]{3,})", true).unwrap();
        let text = "Auth: BEARER  Abc9 next";
        let caps = pattern.find(text, 0).unwrap();
        assert_eq!((&text[caps[2]..caps[3]], &text[caps[4]..caps[5]]), ("BEARER", "Abc9"));
        assert!(pattern.find(text, caps[1]).is_none());
    }

    #[test]
    fn rules_text_out_by_its_letters() {
        let jwt = Pattern::new(r"\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{2,}", false).unwrap();
        let may = |pattern: &Pattern, text: &str| pattern.may_match(letters(text), text);
        assert!(!may(&jwt, "/checkout/payment"));
        assert!(!may(&jwt, "Jay eyes the 1.2 release"));
        assert!(may(&jwt, "eyJhbGciOiJIUzI1NiJ9.eyJzdWIi"));
        let assigned = Pattern::new(r"(?:secret|api[_-]?key)[ \t]*[:=]", true).unwrap();
        assert!(!may(&assigned, "request finished: status=200 route=/carts"));
        assert!(may(&assigned, "API-Key: abc"));
    }

    #[test]
    fn refuses_what_it_cannot_run() {
        for source in ["(?=a)", "(?<n>a)", r"\1", "a{3,2}", "(a", "a)", "[a", "*a", r"\p{L}"] {
            assert!(Pattern::new(source, false).is_none(), "{source}");
        }
    }

    #[test]
    fn a_long_hostile_string_takes_linear_time() {
        let pattern = Pattern::new(r"([A-Za-z0-9_.-]*(?:secret|token)[A-Za-z0-9_.-]*=)([^\s]{3,})", true).unwrap();
        let text = "a".repeat(200_000);
        let started = std::time::Instant::now();
        assert!(pattern.find(&text, 0).is_none());
        assert!(started.elapsed() < std::time::Duration::from_secs(2), "{:?}", started.elapsed());
    }
}
